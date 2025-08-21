package main

import (
	"fmt"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

var (
	authProxy       *httputil.ReverseProxy
	usersProxy      *httputil.ReverseProxy
	multimediaProxy *httputil.ReverseProxy
	tenantsProxy    *httputil.ReverseProxy
)

func main() {
	log.Print("starting server...")
	err := godotenv.Load()
	if err != nil {
		log.Fatal("Error loading .env file")
	}
	// Determine port for HTTP service.
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
		log.Printf("defaulting to port %s", port)
	}

	initReverseProxies()
	http.HandleFunc("/", handler)

	// Start HTTP server.
	log.Printf("listening on port %s", port)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%s", port), nil))
}

func initReverseProxies() {
	authURL, _ := url.Parse(os.Getenv("AUTH_SERVICE_URL"))
	if authURL != nil {
		authProxy = httputil.NewSingleHostReverseProxy(authURL)
	}

	usersURL, _ := url.Parse(os.Getenv("USERS_SERVICE_URL"))
	if usersURL != nil {
		usersProxy = httputil.NewSingleHostReverseProxy(usersURL)
		usersProxy.Director = func(req *http.Request) {
			req.URL.Scheme = usersURL.Scheme
			req.URL.Host = usersURL.Host
			req.Host = usersURL.Host
			if !strings.HasPrefix(req.URL.Path, "/") {
				req.URL.Path = "/" + req.URL.Path
			}
		}
	}

	multimediaURL, _ := url.Parse(os.Getenv("MULTIMEDIA_SERVICE_URL"))
	if multimediaURL != nil {
		multimediaProxy = httputil.NewSingleHostReverseProxy(multimediaURL)
	}

	tenantsURL, _ := url.Parse(os.Getenv("TENANTS_SERVICE_URL"))
	if tenantsURL != nil {
		tenantsProxy = httputil.NewSingleHostReverseProxy(tenantsURL)
	}
}

func handler(w http.ResponseWriter, r *http.Request) {
	var targetProxy *httputil.ReverseProxy
	switch {
	case strings.HasPrefix(r.URL.Path, "/auth"):
		targetProxy = authProxy
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/auth")
		if r.URL.Path == "" {
			r.URL.Path = "/"
		}
	case strings.HasPrefix(r.URL.Path, "/users"):
		targetProxy = usersProxy
		newPath := strings.TrimPrefix(r.URL.Path, "/users")
		if newPath == "" || newPath == "/" {
			newPath = "/users"
		} else {
			newPath = "/users" + newPath
		}
		r.URL.Path = newPath
	case strings.HasPrefix(r.URL.Path, "/multimedia"):
		targetProxy = multimediaProxy
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/multimedia")
		if r.URL.Path == "" {
			r.URL.Path = "/"
		}
	case strings.HasPrefix(r.URL.Path, "/tenants"):
		targetProxy = tenantsProxy
		r.URL.Path = strings.TrimPrefix(r.URL.Path, "/tenants")
		if r.URL.Path == "" {
			r.URL.Path = "/"
		}
	default:
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}

	if targetProxy == nil {
		http.Error(w, "Microservice not configured or available", http.StatusInternalServerError)
		return
	}

	targetProxy.ServeHTTP(w, r)
}
