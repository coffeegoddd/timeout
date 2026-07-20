package main

import (
	"context"
	"database/sql"
	"flag"
	"io"
	"log"
	"net"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

var (
	doltAddr  = flag.String("dolt", "127.0.0.1:3306", "running dolt sql-server address")
	proxyAddr = flag.String("proxy", "127.0.0.1:33306", "in-process proxy listen address")
	user      = flag.String("user", "root", "mysql user")
	pass      = flag.String("pass", "", "mysql password")
	query     = flag.String("query", "SELECT SLEEP(600)", "query the victim runs, then abandons")
	abandonMs = flag.Int("abandon", 2000, "how long the client waits before giving up, ms")
)

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime)

	go serveProxy(*proxyAddr, *doltAddr)
	time.Sleep(100 * time.Millisecond)

	c := driver.NewConfig()
	c.User = *user
	c.Passwd = *pass
	c.Net = "tcp"
	c.Addr = *proxyAddr
	c.AllowNativePasswords = true
	db, err := sql.Open("mysql", c.FormatDSN())
	if err != nil {
		log.Fatal(err)
	}
	db.SetMaxOpenConns(1)

	log.Printf("running %q, then abandoning after %dms with the socket left open", *query, *abandonMs)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*abandonMs)*time.Millisecond)
	defer cancel()
	_, err = db.ExecContext(ctx, *query)
	log.Printf("client gave up: %v", err)
	log.Printf("the query is still running server-side with no client; check SHOW PROCESSLIST, then restart the server")

	select {}
}

func serveProxy(listen, target string) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatal(err)
	}
	for {
		client, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			backend, err := net.Dial("tcp", target)
			if err != nil {
				client.Close()
				return
			}
			go io.Copy(backend, client)
			io.Copy(client, backend)
		}()
	}
}
