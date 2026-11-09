package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"time"

	pb "amazon-saga-go/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func main() {
	customerID := flag.String("customer", "customer-1", "customer ID")
	productID := flag.String("product", "product-1", "product ID")
	quantity := flag.Int("quantity", 1, "order quantity")
	price := flag.Float64("price", 10, "price per item")
	idempotencyKey := flag.String("idempotency-key", "", "idempotency key (reuse to safely retry order creation)")
	statusID := flag.String("status", "", "look up an order status by ID, for example ORD-10")
	flag.Parse()

	if *statusID != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost:8080/orders/"+url.PathEscape(*statusID), nil)
		if err != nil {
			log.Fatalf("Error creating status request: %v", err)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			log.Fatalf("Error querying order status: %v", err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			log.Fatalf("Error querying order status: %s", response.Status)
		}

		var order struct {
			OrderID string `json:"order_id"`
			Status  string `json:"status"`
		}
		if err := json.NewDecoder(response.Body).Decode(&order); err != nil {
			log.Fatalf("Error decoding order status: %v", err)
		}
		fmt.Printf("Order status: ID=%s Status=%s\n", order.OrderID, order.Status)
		return
	}

	if *quantity < 1 || int64(*quantity) > 2147483647 {
		log.Fatal("quantity must be between 1 and 2147483647")
	}

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Error connecting to order service: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := *idempotencyKey
	if key == "" {
		randomBytes := make([]byte, 16)
		if _, err := rand.Read(randomBytes); err != nil {
			log.Fatalf("Error generating idempotency key: %v", err)
		}
		key = hex.EncodeToString(randomBytes)
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "idempotency-key", key)

	response, err := pb.NewOrderAPIClient(conn).CreateOrder(ctx, &pb.CreateOrderRequest{
		CustomerId: *customerID,
		ProductId:  *productID,
		Quantity:   int32(*quantity),
		Price:      *price,
	})
	if err != nil {
		log.Fatalf("Error creating order: %v", err)
	}

	fmt.Printf("Order created: ID=%s Status=%s Idempotency-Key=%s\n", response.OrderId, response.Status, key)
}
