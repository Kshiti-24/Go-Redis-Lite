package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/kshiti-24/go-redis-lite/internal/server"
)

func validateInit(flags server.FlagEntry) {
	if flags.Port < 1 || flags.Port > 65535 {
		fmt.Fprintf(os.Stderr, "Invalid port %d\n", flags.Port)
		os.Exit(1)
	}

	if len(flags.Replicaof) != 0 {
		parts := strings.Fields(flags.Replicaof)
		if len(parts) != 2 {
			fmt.Fprintf(os.Stderr, "Invalid replicaof %s\n", flags.Replicaof)
			os.Exit(1)
		}

		port, err := strconv.Atoi(parts[1])
		if err != nil || port < 1 || port > 65535{
			fmt.Fprintf(os.Stderr, "Invalid port in replicaof %s\n", flags.Replicaof)
			os.Exit(1)
		}
	}
}

func validateRdbFlags(flags server.FlagEntry, handler *server.Handler) {
	if len(flags.Dir) != 0 && len(flags.Dbfilename) != 0 {
		data, err := server.ResolvePath(flags.Dir, flags.Dbfilename)
		if err != nil {
			fmt.Fprintf(os.Stderr, "RDB load error: %v\n", err)
			return
		}
		fmt.Fprintf(os.Stderr, "RDB loaded bytes: %d\n", len(data))
		server.ReadRdbFileData(data, handler)
	}
}

func readAllFlags() server.FlagEntry{
	port := flag.Int("port", 6379, "port to listen on")
	replicaof := flag.String("replicaof", "", "to create replica")
	dir := flag.String("dir", "", "to get dir")
	dbfilename := flag.String("dbfilename", "", "to get dbfilename")
	appendonly := flag.String("appendonly", "", "appendonly")
	appenddirname := flag.String("appenddirname", "", "appenddirname")
	appendfilename := flag.String("appendfilename", "", "appendfilename")
	appendfsync := flag.String("appendfsync", "", "appendfsync")
	flag.Parse()

	if len(*dir) == 0 {
		currentDir, err := os.Getwd()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error in getting current working direcrtory err:%s\n", err)
			os.Exit(1)
		}
		*dir = currentDir
	}
	if len(*appendonly) == 0 {
		*appendonly = "no"
	}
	if len(*appenddirname) == 0 {
		*appenddirname = "appendonlydir"
	}
	if len(*appendfilename) == 0 {
		*appendfilename = "appendonly.aof"
	}
	if len(*appendfsync) == 0 {
		*appendfsync = "everysec"
	}

	allFlags := server.FlagEntry{
		Port: *port,
		Replicaof: strings.TrimSpace(*replicaof),
		Dir: *dir,
		Dbfilename: *dbfilename,
		Appendonly: *appendonly,
		Appenddirname: *appenddirname,
		Appendfilename: *appendfilename,
		Appendfsync: *appendfsync,
	}
	return allFlags
}

func CheckAndCreateFile(flags server.FlagEntry) string {
	dirPath := filepath.Join(flags.Dir, flags.Appenddirname)
	if err := os.MkdirAll(dirPath, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Error in creating or checking directory when appendonly is yes err:%s\n", err)
		os.Exit(1)
	}

	defaultAofName := flags.Appendfilename + ".1.incr.aof"
	manifestFilePath := filepath.Join(dirPath, flags.Appendfilename+".manifest")

	fileData, err := os.ReadFile(manifestFilePath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(os.Stderr, "Error in reading manifest file when appendonly is yes err:%s\n", err)
		os.Exit(1)
	}

	activeAofFile := defaultAofName
	if errors.Is(err, os.ErrNotExist) {
		manifestContent := fmt.Appendf(nil, "file %s seq 1 type i\n", defaultAofName)
		if err := os.WriteFile(manifestFilePath, manifestContent, 0644); err != nil {
			fmt.Fprintf(os.Stderr, "Error in writing manifest file when appendonly is yes err:%s\n", err)
			os.Exit(1)
		}
	} else {
		for line := range strings.SplitSeq(string(fileData), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 6 && fields[0] == "file" && fields[4] == "type" && fields[5] == "i" {
				activeAofFile = fields[1]
				break
			}
		}
	}

	aofPath := filepath.Join(dirPath, activeAofFile)
	file, err := os.OpenFile(aofPath, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error in creating file when appendonly is yes err:%s\n", err)
		os.Exit(1)
	}
	file.Close()

	return aofPath
}

func main() {
	fmt.Println("Logs from your program will appear here!")
	allFlags := readAllFlags()

	validateInit(allFlags)
	
	var masterConn net.Conn
	store := server.NewStore()
	handler := server.NewHandler(store)
	validateRdbFlags(allFlags, handler)

	if strings.EqualFold(allFlags.Appendonly, "yes") {
		aofPath := CheckAndCreateFile(allFlags)
		handler.SetAOFPath(aofPath)
		if err := handler.ReplayAOF(aofPath, allFlags); err != nil {
			fmt.Fprintf(os.Stderr, "AOF replay error: %v\n", err)
			os.Exit(1)
		}
	}

	if allFlags.Replicaof != "" {
		var rem []byte
		var err error
		masterConn, rem, err = server.StartReplicationHandshake(allFlags)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Replication handshake failed: %v\n", err)
			os.Exit(1)
		}
		if masterConn != nil {
			go handleClient(masterConn, handler, allFlags, true, rem)
		}
	}

	addr := fmt.Sprintf("0.0.0.0:%d", allFlags.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to bind to port %d: %v\n", allFlags.Port, err)
		os.Exit(1)
	}
	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handleClient(conn, handler, allFlags, false, nil)
	}
}

func handleClient(conn net.Conn, handler *server.Handler, flags server.FlagEntry, isReplication bool, rem []byte) {
	defer conn.Close()

	tx := server.NewTxSession()
	handler.InitSessionAuth(tx, isReplication)
	defer handler.CleanupSubscriptions(conn, tx)
	if len(rem) > 0 {
		rem = handler.ProcessPending(conn, tx, rem, flags, isReplication)
	}

	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			rem = append(rem, buf[:n]...)
			rem = handler.ProcessPending(conn, tx, rem, flags, isReplication)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				fmt.Println("Read error:", err)
			}
			return
		}
	}
}