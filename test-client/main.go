package main

import (
	"context"
	"log"
	"time"

	pb "amazon-saga-go/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Could not connect: %v", err)
	}
	defer conn.Close()

	client := pb.NewOrderAPIClient(conn)

	req := &pb.CreateOrderRequest{
		ProductId: "PROD-999",
		Quantity:  2,
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	log.Println("Sending create order request...")
	res, err := client.CreateOrder(ctx, req)
	if err != nil {
		log.Fatalf("Error during gRPC call: %v", err)
	}

	log.Printf("SUCCESS! Response received -> ID: %s | Status: %s", res.OrderId, res.Status)
}
