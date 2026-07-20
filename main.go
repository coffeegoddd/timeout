package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

var (
	doltAddr  = flag.String("dolt", "127.0.0.1:3306", "address of the running dolt sql-server")
	user      = flag.String("user", "root", "mysql user")
	pass      = flag.String("pass", "", "mysql password")
	proxyAddr = flag.String("proxy", "127.0.0.1:33306", "address the in-process proxy listens on")
	mode      = flag.String("mode", "sleep", "victim query: 'sleep' (SELECT SLEEP) or 'commit' (large DOLT_COMMIT)")
	sleepSecs = flag.Int("sleep", 30, "duration of the victim query, seconds (sleep mode)")
	rows      = flag.Int("rows", 300000, "rows staged before DOLT_COMMIT (commit mode)")
	abandonMs = flag.Int("abandon", 2000, "how long the client waits before giving up, ms")
	watchSecs = flag.Int("watch", 20, "how long to watch the processlist after abandon, seconds")
	closeConn = flag.Bool("close", false, "control run: client cleanly CLOSES the socket instead of leaving it open")
)

func dsn(addr, db string) string {
	c := driver.NewConfig()
	c.User = *user
	c.Passwd = *pass
	c.Net = "tcp"
	c.Addr = addr
	c.DBName = db
	c.AllowNativePasswords = true
	return c.FormatDSN()
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	mon, err := sql.Open("mysql", dsn(*doltAddr, ""))
	must(err)
	defer mon.Close()
	mon.SetMaxOpenConns(2)
	if err := mon.Ping(); err != nil {
		log.Fatalf("cannot reach dolt sql-server at %s: %v\n"+
			"start one with: dolt sql-server -H 127.0.0.1 -P 3306 -u root", *doltAddr, err)
	}
	exec(mon, "CREATE DATABASE IF NOT EXISTS repro")
	exec(mon, "CREATE TABLE IF NOT EXISTS repro.t (id INT PRIMARY KEY AUTO_INCREMENT, v INT)")

	p := newProxy(*proxyAddr, *doltAddr)
	go p.serve()
	defer p.closeAll()
	time.Sleep(100 * time.Millisecond)

	victimQuery, needsBigInsert := buildVictimQuery()
	log.Printf("victim query: %s", victimQuery)

	go runVictim(p, victimQuery, needsBigInsert)

	watchProcesslist(mon)
}

func runVictim(p *proxy, victimQuery string, needsBigInsert bool) {
	vdb, err := sql.Open("mysql", dsn(*proxyAddr, "repro"))
	if err != nil {
		log.Printf("victim open: %v", err)
		return
	}
	defer vdb.Close()
	vdb.SetMaxOpenConns(1)

	if needsBigInsert {
		c, err := vdb.Conn(context.Background())
		if err != nil {
			log.Printf("victim conn: %v", err)
			return
		}
		if _, err := c.ExecContext(context.Background(), "SET autocommit=0"); err != nil {
			log.Printf("victim set autocommit: %v", err)
			return
		}
		log.Printf("victim staging %d rows...", *rows)
		batch := 5000
		for i := 0; i < *rows; i += batch {
			var vals strings.Builder
			for j := 0; j < batch && i+j < *rows; j++ {
				if j > 0 {
					vals.WriteByte(',')
				}
				vals.WriteString("(0)")
			}
			if _, err := c.ExecContext(context.Background(),
				"INSERT INTO t (v) VALUES "+vals.String()); err != nil {
				log.Printf("victim stage insert: %v", err)
				return
			}
		}
		log.Printf("victim staged; now issuing DOLT_COMMIT and abandoning")
		ctx, cancel := context.WithTimeout(context.Background(),
			time.Duration(*abandonMs)*time.Millisecond)
		defer cancel()
		_, err = c.ExecContext(ctx, victimQuery)
		log.Printf("victim DOLT_COMMIT returned: %v (client is giving up now)", err)
		handleAbandon(p)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(*abandonMs)*time.Millisecond)
	defer cancel()
	_, err = vdb.ExecContext(ctx, victimQuery)
	log.Printf("victim query returned: %v (client is giving up now)", err)
	handleAbandon(p)
}

func buildVictimQuery() (string, bool) {
	switch *mode {
	case "commit":
		return "CALL DOLT_COMMIT('-Am', 'abandoned commit')", true
	default:
		return fmt.Sprintf("SELECT SLEEP(%d)", *sleepSecs), false
	}
}

func handleAbandon(p *proxy) {
	if *closeConn {
		log.Printf("CONTROL: closing dolt-side socket (FIN) -> connWatcher should reap")
		p.closeBackends()
	} else {
		log.Printf("BUG: leaving dolt-side socket OPEN (half-open client) -> no FIN, no reap")
	}
}

func watchProcesslist(mon *sql.DB) {
	deadline := time.Now().Add(time.Duration(*watchSecs) * time.Second)
	firstSeen := false
	for time.Now().Before(deadline) {
		id, tsecs, state, info := findVictim(mon)
		if id != 0 {
			firstSeen = true
			log.Printf("PROCESSLIST: id=%d time=%ds state=%q info=%q  <-- still running, no client",
				id, tsecs, state, truncate(info, 60))
		} else if firstSeen {
			log.Printf("PROCESSLIST: victim query is GONE (server reaped it)")
			return
		}
		time.Sleep(1 * time.Second)
	}
	id, tsecs, _, _ := findVictim(mon)
	if id == 0 {
		log.Printf("RESULT: query gone by end of watch window")
		return
	}
	log.Printf("RESULT: after %ds the abandoned query is STILL running (id=%d, time=%ds). "+
		"The server never reaped it. Issuing KILL QUERY %d ...", *watchSecs, id, tsecs, id)
	exec(mon, fmt.Sprintf("KILL QUERY %d", id))
	time.Sleep(500 * time.Millisecond)
	if id2, _, _, _ := findVictim(mon); id2 == 0 {
		log.Printf("RESULT: KILL ended it. <<< BUG CONFIRMED: only an explicit KILL reaps " +
			"the abandoned query; the server does not do it on its own. >>>")
	} else {
		log.Printf("RESULT: still present after KILL (id=%d) -- investigate", id2)
	}
}

func findVictim(mon *sql.DB) (id uint64, timeSecs int, state, info string) {
	rowsIt, err := mon.Query(
		"SELECT id, time, state, COALESCE(info,'') FROM information_schema.processlist " +
			"WHERE info LIKE '%SLEEP%' OR info LIKE '%DOLT_COMMIT%'")
	if err != nil {
		log.Printf("processlist query: %v", err)
		return 0, 0, "", ""
	}
	defer rowsIt.Close()
	for rowsIt.Next() {
		var i uint64
		var t int
		var st, inf string
		if err := rowsIt.Scan(&i, &t, &st, &inf); err != nil {
			continue
		}
		if strings.Contains(strings.ToLower(inf), "information_schema.processlist") {
			continue
		}
		return i, t, st, inf
	}
	return 0, 0, "", ""
}

type proxy struct {
	listen   string
	target   string
	mu       sync.Mutex
	backends []net.Conn
}

func newProxy(listen, target string) *proxy { return &proxy{listen: listen, target: target} }

func (p *proxy) serve() {
	ln, err := net.Listen("tcp", p.listen)
	if err != nil {
		log.Fatalf("proxy listen: %v", err)
	}
	for {
		client, err := ln.Accept()
		if err != nil {
			return
		}
		go p.handle(client)
	}
}

func (p *proxy) handle(client net.Conn) {
	backend, err := net.Dial("tcp", p.target)
	if err != nil {
		client.Close()
		return
	}
	p.mu.Lock()
	p.backends = append(p.backends, backend)
	p.mu.Unlock()

	go func() {
		io.Copy(backend, client)
	}()
	io.Copy(client, backend)
}

func (p *proxy) closeBackends() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range p.backends {
		b.Close()
	}
}

func (p *proxy) closeAll() { p.closeBackends() }

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func exec(db *sql.DB, q string) {
	if _, err := db.Exec(q); err != nil {
		log.Fatalf("exec %q: %v", truncate(q, 40), err)
	}
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
