package freeport

import (
	"net"
	"testing"
)

func serve(string)            {}
func serveOn(net.Listener)    {}
func check(*testing.T, error) {}

func TestReleased(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	address := listener.Addr().String()
	if err := listener.Close(); err != nil { // want `可能被并行的测试占用`
		t.Fatal(err)
	}
	serve(address)
}

func TestReleasedInClosure(t *testing.T) {
	func() {
		listener, _ := net.Listen("tcp", ":0")
		_ = listener.Close() // want `可能被并行的测试占用`
		serve(listener.Addr().String())
	}()
}

func TestHandedOver(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	defer listener.Close()
	t.Cleanup(func() { _ = listener.Close() })
	serveOn(listener)
}

func TestFixedPort(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:7400")
	check(t, err)
	_ = listener.Close()
}

func TestRetries(t *testing.T) {
	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	//lint:allow freeport 端口被占用时重试
	_ = listener.Close()
}
