package main

import (
	"context"
	"fmt"
	"log"
	"net"

	// Importamos el paquete del código generado.
	// Reemplaza "tu-proyecto" con el nombre del módulo de tu proyecto Go.
	pb "api-gateway/proto"

	"google.golang.org/grpc"
)

// Definimos una estructura 'server' que implementará la interfaz del servicio generada.
type server struct {
	// Es obligatorio incrustar este struct para mantener la compatibilidad hacia adelante.
	pb.UnimplementedGreeterServiceServer
}

// SayHello es la implementación de nuestro método RPC.
// Este es el método que tu API Gateway llamará.
func (s *server) SayHello(ctx context.Context, req *pb.HelloRequest) (*pb.HelloResponse, error) {
	// Imprimimos en la consola del microservicio para saber que recibimos una llamada.
	log.Printf("Recibida la petición de saludo para: %s", req.GetName())

	// Creamos y retornamos la respuesta.
	// En un caso real, aquí consultarías una base de datos o harías otra lógica de negocio.
	return &pb.HelloResponse{
		Greeting: "Hola, " + req.GetName() + "! 👋",
	}, nil
}

func main() {
	// El microservicio escuchará en el puerto 50051.
	port := ":50051"
	lis, err := net.Listen("tcp", port)
	if err != nil {
		log.Fatalf("Error al escuchar en el puerto %s: %v", port, err)
	}

	// Creamos una nueva instancia de nuestro servidor gRPC.
	s := grpc.NewServer()

	// Registramos nuestro servicio 'Greeter' en el servidor gRPC.
	pb.RegisterGreeterServiceServer(s, &server{})

	log.Printf("🚀 Microservicio gRPC escuchando en %s", port)

	// Iniciamos el servidor.
	if err := s.Serve(lis); err != nil {
		log.Fatalf("Error al iniciar el servidor: %v", err)
	}
}
