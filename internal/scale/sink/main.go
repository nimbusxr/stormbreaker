// Command sink is a target for the scale tests: an HTTP server that answers every request at
// once and counts it, in a process of its own, so the driver's measurements are the driver's.
//
//	go run ./internal/scale/sink -addr 127.0.0.1:18200
//
// -lean answers HTTP/1.1 with as little work as a server can do, so that it takes far fewer cores
// than what it measures; without it, Go's own server answers. -tls serves HTTPS with a certificate
// it makes, written to the file -cert names, and offers HTTP/2 unless -lean. GET /count answers how
// many other requests it has answered.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

var answered atomic.Int64

func main() {
	addr := flag.String("addr", "127.0.0.1:18200", "where to listen")
	lean := flag.Bool("lean", false, "answer HTTP/1.1 with as little work as possible")
	secure := flag.Bool("tls", false, "serve HTTPS, with a certificate it makes")
	cert := flag.String("cert", "", "the file to write the certificate to")
	names := flag.String("names", "127.0.0.1,localhost", "the hosts the certificate is for")
	flag.Parse()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	if *secure {
		c, err := selfSigned(strings.Split(*names, ","), *cert)
		if err != nil {
			log.Fatal(err)
		}
		protos := []string{"h2", "http/1.1"}
		if *lean {
			protos = protos[1:]
		}
		ln = tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{c}, NextProtos: protos, MinVersion: tls.VersionTLS12})
	}
	if *lean {
		log.Fatal(serveLean(ln))
	}
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/count" {
			fmt.Fprint(w, answered.Load())
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		answered.Add(1)
		w.WriteHeader(http.StatusAccepted)
	})}
	log.Fatal(srv.Serve(ln))
}

func serveLean(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer c.Close()
			if err := lean(c); !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				log.Print(err)
			}
		}()
	}
}

var (
	accepted      = []byte("HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n")
	contentLength = []byte("content-length:")
	countPath     = []byte("GET /count ")
)

// lean answers one connection's requests until it fails, or ends (io.EOF). It reads bodies with a Content-Length only, which is all
// the driver sends.
func lean(c net.Conn) error {
	r := bufio.NewReaderSize(c, 32<<10)
	for {
		line, err := r.ReadSlice('\n')
		if err != nil {
			return err
		}
		count := bytes.HasPrefix(line, countPath)
		var size int
		for {
			line, err := r.ReadSlice('\n')
			if err != nil {
				return err
			}
			if len(line) <= 2 {
				break
			}
			if len(line) > len(contentLength) && bytes.EqualFold(line[:len(contentLength)], contentLength) {
				if size, err = strconv.Atoi(string(bytes.TrimSpace(line[len(contentLength):]))); err != nil {
					return err
				}
			}
		}
		if _, err := r.Discard(size); err != nil {
			return err
		}
		answer := accepted
		if count {
			n := strconv.FormatInt(answered.Load(), 10)
			answer = fmt.Appendf(nil, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(n), n)
		} else {
			answered.Add(1)
		}
		if _, err := c.Write(answer); err != nil {
			return err
		}
	}
}

// selfSigned makes a certificate for hosts, good for a day, and writes it to file.
func selfSigned(hosts []string, file string) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	t := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "stormbreaker scale sink"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			t.IPAddresses = append(t.IPAddresses, ip)
		} else {
			t.DNSNames = append(t.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, t, t, key.Public(), key)
	if err != nil {
		return tls.Certificate{}, err
	}
	if file != "" {
		if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil { //nolint:gosec // a certificate is public
			return tls.Certificate{}, err
		}
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}
