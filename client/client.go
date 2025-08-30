package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/mdzahid786/chat-grpc/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)
const PORT = "localhost:8003"
func main() {
	grpcClient, err := grpc.NewClient(PORT, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to connect to server %s", err.Error())
	}
	defer grpcClient.Close()
	client := proto.NewChatServiceClient(grpcClient)
	stream, err := client.Chat(context.Background())
	if err != nil {
		log.Fatalf("Failed to receive stream %s", err.Error())
	}

	// Promopt for username
	reader := bufio.NewReader(os.Stdin)
	fmt.Print("Enter your name: ")
	user, _ := reader.ReadString('\n')
	user = user[:len(user)-1]

	// Goroutine receive message
	go func(){
		in, err := stream.Recv()
		if err != nil {
			log.Fatalf("Failed to receive message %s", err.Error())
		} 
		fmt.Printf("%s [%s]: %s\n", in.User, in.Timestamp, in.Message)
	}()

	for {
		fmt.Print(">")
		text, _ := reader.ReadString('\n')
		text = text[:len(text)-1]
		if text == "exit" {
			break
		}
		err := stream.Send(&proto.ChatMessage{
				User: user, 
				Message: text, 
				Timestamp: time.Now().Format(time.RFC3339),
			})
		if err != nil {
			log.Fatalf("Failed to send message %s", err.Error())
		}
	}
}