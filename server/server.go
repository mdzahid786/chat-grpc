package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"sync"

	pb "github.com/mdzahid786/chat-grpc/proto"
	"google.golang.org/grpc"
)
const PORT = ":8003"
type ChatServer struct {
	pb.UnimplementedChatServiceServer
	mu sync.Mutex
	clients map[string]pb.ChatService_ChatServer
}

func NewChatServer()*ChatServer{
	return &ChatServer{
		clients: make(map[string]pb.ChatService_ChatServer),
	}
}

func (s *ChatServer) Chat(stream pb.ChatService_ChatServer)error{
	var userName string
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			if userName != "" {
				s.mu.Lock()
				delete(s.clients, userName)
				s.mu.Unlock()
				log.Printf("❌ %s disconnected", userName)
			}
			return nil
		}
		if err != nil {
			return err
		}
		if userName == "" {
			userName = msg.User
			s.mu.Lock()
			s.clients[userName] = stream
			s.mu.Unlock()
		}
		log.Printf("📩 %s: %s", msg.User, msg.Message)

		// Broadcast to all clients
		s.broadcast(msg)
	}
}

func (s *ChatServer) broadcast(msg *pb.ChatMessage){
	s.mu.Lock()
    clients := make(map[string]pb.ChatService_ChatServer, len(s.clients))
    for u, c := range s.clients {
        clients[u] = c
    }
    s.mu.Unlock()

	for user, clientStream := range(clients){
		if user == msg.User {
			continue
		}
		err := clientStream.Send(msg)
		if err != nil {
			log.Printf("⚠️ Failed to send to %s: %v", user, err)
		} 
	}
}

func main() {
	lis, err := net.Listen("tcp", PORT)
	if err != nil {
		log.Fatalf("failed to connect tcp %s", err.Error())
	}

	grpcServer := grpc.NewServer()
	pb.RegisterChatServiceServer(grpcServer, NewChatServer())

	fmt.Println("🚀 Chat server running on", PORT)
	err = grpcServer.Serve(lis)
	if err != nil {
		log.Fatalf("Failed to serve %s", err.Error())
	}
}