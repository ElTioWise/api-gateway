package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"time"

	pb "api-gateway/proto"
	"github.com/joho/godotenv"
	"github.com/streadway/amqp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	authProxy       *httputil.ReverseProxy
	usersProxy      *httputil.ReverseProxy
	multimediaProxy *httputil.ReverseProxy
	rabbitConn      *amqp.Connection
	rabbitChannel   *amqp.Channel
)

type LogEntry struct {
	Timestamp     time.Time `json:"@timestamp"`
	Level         string    `json:"level"`
	Message       string    `json:"message"`
	Method        string    `json:"method"`
	URI           string    `json:"uri"`
	RemoteAddr    string    `json:"host"`
	StatusCode    int       `json:"status_code"`
	Duration      string    `json:"duration"`
	Service       string    `json:"service"`
	UserAgent     string    `json:"user_agent,omitempty"`
	ContentLength int64     `json:"content_length,omitempty"`
}

// ResponseWriter wrapper para capturar el status code
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
func initRabbitMQ() error {
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
		log.Printf("Using default RabbitMQ URL: %s", rabbitURL)
	}

	var err error
	rabbitConn, err = amqp.Dial(rabbitURL)
	if err != nil {
		return fmt.Errorf("failed to connect to RabbitMQ: %v", err)
	}

	rabbitChannel, err = rabbitConn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open RabbitMQ channel: %v", err)
	}

	queueName := os.Getenv("RABBITMQ_LOGS_QUEUE")
	if queueName == "" {
		queueName = "api_gateway_logs"
	}

	// Solo verificar que la cola existe, sin modificar su configuración
	_, err = rabbitChannel.QueueDeclarePassive(
		queueName, // name
		true,      // durable
		false,     // autoDelete
		false,     // exclusive
		false,     // noWait
		nil,       // args
	)

	if err != nil {
		return fmt.Errorf("queue '%s' doesn't exist or can't be accessed: %v", queueName, err)
	}

	log.Printf("RabbitMQ connection established, using existing queue: %s", queueName)
	return nil
}
func sendLogToRabbitMQ(logEntry LogEntry) {
	if rabbitChannel == nil {
		log.Printf("RabbitMQ channel not available, skipping log: %+v", logEntry)
		return
	}

	queueName := os.Getenv("RABBITMQ_LOGS_QUEUE")
	if queueName == "" {
		queueName = "api_gateway_logs"
	}

	// Convertir log a JSON
	logJSON, err := json.Marshal(logEntry)
	if err != nil {
		log.Printf("Failed to marshal log entry: %v", err)
		return
	}

	// Enviar mensaje a RabbitMQ
	err = rabbitChannel.Publish(
		"",        // exchange
		queueName, // routing key (queue name)
		false,     // mandatory
		false,     // immediate
		amqp.Publishing{
			ContentType: "application/json",
			Body:        logJSON,
			Timestamp:   time.Now(),
		},
	)

	if err != nil {
		log.Printf("Failed to publish log to RabbitMQ: %v", err)
	}
}
func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Guardamos el tiempo de inicio de la petición
		startTime := time.Now()

		// Wrapper para capturar status code
		wrapped := &responseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}

		// Pasamos la petición al siguiente manejador en la cadena
		next.ServeHTTP(wrapped, r)

		// Calculamos la duración total de la petición
		duration := time.Since(startTime)

		// Log más detallado
		log.Printf(
			"[%s] %s %s - Status: %d - Duration: %v",
			r.Method,
			r.RequestURI,
			r.RemoteAddr,
			wrapped.statusCode,
			duration,
		)
		logEntry := LogEntry{
			Timestamp:     startTime,
			Level:         "info",
			Message:       "Request processed",
			Method:        r.Method,
			URI:           r.RequestURI,
			RemoteAddr:    r.RemoteAddr,
			StatusCode:    wrapped.statusCode,
			Duration:      duration.String(),
			Service:       "api-gateway",
			UserAgent:     r.Header.Get("User-Agent"),
			ContentLength: r.ContentLength,
		}
		go sendLogToRabbitMQ(logEntry)
	})
}

func main() {
	log.Print("Starting API Gateway server...")

	// Cargar variables de entorno
	if err := godotenv.Load(".env"); err != nil {
		log.Printf("Warning: Error loading .env file: %v", err)
		// No es fatal, podemos continuar con variables de entorno del sistema
	}

	// Inicializar RabbitMQ
	if err := initRabbitMQ(); err != nil {
		log.Printf("Warning: Failed to initialize RabbitMQ: %v", err)
		log.Printf("Continuing without RabbitMQ logging...")
	}
	defer func() {
		if rabbitChannel != nil {
			rabbitChannel.Close()
		}
		if rabbitConn != nil {
			rabbitConn.Close()
		}
	}()

	// Determinar puerto para el servicio HTTP
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
		log.Printf("Defaulting to port %s", port)
	}

	// Inicializar proxies reversos
	if err := initReverseProxies(); err != nil {
		log.Fatalf("Failed to initialize reverse proxies: %v", err)
	}

	// Configurar router
	mux := http.NewServeMux()
	mux.HandleFunc("/", handler)
	mux.HandleFunc("/health", healthCheckHandler)

	// Aplicar middleware de logging
	loggedMux := loggingMiddleware(mux)

	// Iniciar servidor HTTP
	server := &http.Server{
		Addr:         fmt.Sprintf(":%s", port),
		Handler:      loggedMux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("Listening on port %s", port)
	if err := server.ListenAndServe(); err != nil {
		log.Fatal(err)
	}
}

func initReverseProxies() error {
	var errors []string

	// Inicializar proxy de autenticación
	if authServiceURL := os.Getenv("AUTH_SERVICE_URL"); authServiceURL != "" {
		if authURL, err := url.Parse(authServiceURL); err == nil {
			authProxy = httputil.NewSingleHostReverseProxy(authURL)
			log.Printf("Auth service proxy initialized: %s", authServiceURL)
		} else {
			errors = append(errors, fmt.Sprintf("Invalid AUTH_SERVICE_URL: %v", err))
		}
	} else {
		log.Printf("Warning: AUTH_SERVICE_URL not configured")
	}

	// Inicializar proxy de usuarios
	if usersServiceURL := os.Getenv("USERS_SERVICE_URL"); usersServiceURL != "" {
		if usersURL, err := url.Parse(usersServiceURL); err == nil {
			usersProxy = httputil.NewSingleHostReverseProxy(usersURL)
			// Configurar director personalizado para el servicio de usuarios
			usersProxy.Director = func(req *http.Request) {
				req.URL.Scheme = usersURL.Scheme
				req.URL.Host = usersURL.Host
				req.Host = usersURL.Host
				// Asegurar que la ruta comience con /
				if !strings.HasPrefix(req.URL.Path, "/") {
					req.URL.Path = "/" + req.URL.Path
				}
			}
			log.Printf("Users service proxy initialized: %s", usersServiceURL)
		} else {
			errors = append(errors, fmt.Sprintf("Invalid USERS_SERVICE_URL: %v", err))
		}
	} else {
		log.Printf("Warning: USERS_SERVICE_URL not configured")
	}

	// Inicializar proxy de multimedia
	if multimediaServiceURL := os.Getenv("MULTIMEDIA_SERVICE_URL"); multimediaServiceURL != "" {
		if multimediaURL, err := url.Parse(multimediaServiceURL); err == nil {
			multimediaProxy = httputil.NewSingleHostReverseProxy(multimediaURL)
			log.Printf("Multimedia service proxy initialized: %s", multimediaServiceURL)
		} else {
			errors = append(errors, fmt.Sprintf("Invalid MULTIMEDIA_SERVICE_URL: %v", err))
		}
	} else {
		log.Printf("Warning: MULTIMEDIA_SERVICE_URL not configured")
	}

	if len(errors) > 0 {
		return fmt.Errorf("proxy initialization errors: %s", strings.Join(errors, "; "))
	}

	return nil
}

func healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"healthy","service":"api-gateway"}`)
}

func handler(w http.ResponseWriter, r *http.Request) {
	var targetProxy *httputil.ReverseProxy

	switch {
	case strings.HasPrefix(r.URL.Path, "/auth"):
		if authProxy == nil {
			http.Error(w, "Auth service not available", http.StatusServiceUnavailable)
			return
		}
		targetProxy = authProxy
		// Remover prefijo /auth de la ruta
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/auth")
		if r.URL.Path == "" {
			r.URL.Path = "/"
		}

	case strings.HasPrefix(r.URL.Path, "/users"):
		if usersProxy == nil {
			http.Error(w, "Users service not available", http.StatusServiceUnavailable)
			return
		}
		targetProxy = usersProxy
		// Manejar rutas de usuarios
		newPath := strings.TrimPrefix(r.URL.Path, "/users")
		if newPath == "" || newPath == "/" {
			newPath = "/users"
		} else {
			newPath = "/users" + newPath
		}
		r.URL.Path = newPath

	case strings.HasPrefix(r.URL.Path, "/multimedia"):
		if multimediaProxy == nil {
			http.Error(w, "Multimedia service not available", http.StatusServiceUnavailable)
			return
		}
		targetProxy = multimediaProxy
		// Remover prefijo /multimedia de la ruta
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/multimedia")
		if r.URL.Path == "" {
			r.URL.Path = "/"
		}

	case strings.HasPrefix(r.URL.Path, "/tenants"):
		handleTenantRequest(w, r)
		return

	default:
		http.Error(w, "Route not found", http.StatusNotFound)
		return
	}

	// Verificar que el proxy está disponible
	if targetProxy == nil {
		http.Error(w, "Service temporarily unavailable", http.StatusServiceUnavailable)
		return
	}

	// Configurar headers adicionales
	r.Header.Set("X-Forwarded-For", r.RemoteAddr)
	r.Header.Set("X-Forwarded-Proto", "http")
	if r.TLS != nil {
		r.Header.Set("X-Forwarded-Proto", "https")
	}

	// Proxy la petición
	targetProxy.ServeHTTP(w, r)
}

func handleTenantRequest(w http.ResponseWriter, r *http.Request) {
	// Obtener dirección del microservicio gRPC desde variables de entorno
	grpcServiceAddr := os.Getenv("GRPC_SERVICE_ADDR")
	if grpcServiceAddr == "" {
		grpcServiceAddr = "localhost:50051" // Valor por defecto
	}

	// Crear conexión con el servidor gRPC
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, grpcServiceAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(), // Esperar hasta que la conexión esté establecida
	)
	if err != nil {
		log.Printf("Failed to connect to gRPC service at %s: %v", grpcServiceAddr, err)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil {
			log.Printf("Error closing gRPC connection: %v", cerr)
		}
	}()

	// Crear cliente para el GreeterService
	client := pb.NewGreeterServiceClient(conn)

	// Extraer nombre de la URL: /tenants/world -> "world"
	name := strings.TrimPrefix(r.URL.Path, "/tenants/")
	if name == "" || name == "/" {
		name = "world" // Valor por defecto
	}
	// Limpiar posibles barras adicionales
	name = strings.Trim(name, "/")

	// Crear contexto con timeout para la petición gRPC
	reqCtx, reqCancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer reqCancel()

	// Realizar llamada gRPC
	response, err := client.SayHello(reqCtx, &pb.HelloRequest{
		Name: name,
	})
	if err != nil {
		log.Printf("gRPC call failed: %v", err)
		http.Error(w, "Failed to communicate with service", http.StatusInternalServerError)
		return
	}

	// Configurar headers de respuesta
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	// Escribir respuesta JSON
	fmt.Fprintf(w, `{"message":"%s","service":"tenants"}`, response.GetGreeting())
}
