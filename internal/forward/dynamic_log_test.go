package forward

import (
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/maxzhang666/ops-tunnel/internal/config"
)

func TestDynamicForwarder_AuthFailureLogOmitsCredentials(t *testing.T) {
	fwd := NewDynamicForwarder(config.Mapping{
		Socks5: &config.Socks5Cfg{Auth: config.Socks5UserPass, Username: "account", Password: "expected"},
	})
	messages := make(chan string, 1)
	fwd.SetLogger(func(_ string, message string) { messages <- message })
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	client.SetDeadline(time.Now().Add(time.Second))
	fwd.active.Add(1)
	fwd.activeCnt.Add(1)
	go fwd.handleConn(server)
	if _, err := client.Write([]byte{5, 1, 2}); err != nil {
		t.Fatal(err)
	}
	var reply [2]byte
	if _, err := io.ReadFull(client, reply[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Write([]byte{1, 7, 'p', 'r', 'i', 'v', 'a', 't', 'e', 6, 'h', 'i', 'd', 'd', 'e', 'n'}); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, reply[:]); err != nil {
		t.Fatal(err)
	}
	if reply[1] != 1 {
		t.Fatalf("bad credentials were accepted: %x", reply)
	}
	select {
	case message := <-messages:
		if strings.Contains(message, "private") || strings.Contains(message, "hidden") || strings.Contains(message, "account") || !strings.Contains(message, "auth failed") {
			t.Fatalf("authentication log must omit credentials while retaining cause: %q", message)
		}
	case <-time.After(time.Second):
		t.Fatal("authentication failure did not produce a log")
	}
}
