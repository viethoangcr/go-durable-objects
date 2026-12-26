// Command testbucket serves an empty in-memory S3 endpoint on loopback, so tests
// can restart the inventory service without losing its objects. It checks no
// credentials and is for tests only.
package main

import (
	"log"
	"net"
	"net/http"

	"github.com/viethoangcr/go-durable-objects/godotest"
)

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("listening on http://%s", ln.Addr())
	log.Fatal(http.Serve(ln, godotest.NewBucket()))
}
