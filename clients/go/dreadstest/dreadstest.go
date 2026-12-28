// Package dreadstest runs a real server for tests, in place of an imitation of one.
//
//	func TestX(t *testing.T) {
//		rdb := dreadstest.Start(t).Client()
//		rdb.Set(ctx, "k", "v", 0)
//	}
//
// It is there in some 10 ms and nobody else reaches it: no TCP port, only a unix socket in a directory of
// its own, which goes with it. It ends with the test, and with this process, however that ends.
package dreadstest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	redis "github.com/caetanus/dreads/clients/go"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// Server is a dreads of one's own.
type Server struct {
	Path string // of its unix socket
	Dir  string // where it keeps its files

	cmd   *exec.Cmd
	stdin io.Closer
	ended chan struct{}
	once  sync.Once
}

// Binary is the dreads to run: $DREADS_BIN, or the one in the PATH.
func Binary() (string, error) {
	if b := os.Getenv("DREADS_BIN"); b != "" {
		return b, nil
	}
	b, err := exec.LookPath("dreads")
	if err != nil {
		return "", errors.New("no dreads: put it in the PATH, or its path in DREADS_BIN")
	}
	return b, nil
}

// Start is New for a test, which fails if there is no server, and at whose end the server ends.
func Start(t testing.TB, options ...string) *Server {
	t.Helper()
	s, err := New(options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

// New starts an empty server, which is up when it returns. The options are those of its command line:
// New("--shards", "4").
func New(options ...string) (*Server, error) {
	bin, err := Binary()
	if err != nil {
		return nil, err
	}
	// (short: the path of a unix socket has 107 bytes at most)
	dir, err := os.MkdirTemp("", "dreads-")
	if err != nil {
		return nil, err
	}
	s := &Server{Path: filepath.Join(dir, "s"), Dir: dir, ended: make(chan struct{})}
	args := append([]string{"--port", "0", "--dir", dir, "--unixsocket", s.Path, "--exit-with-stdin", "yes"}, options...)
	s.cmd = exec.Command(bin, args...)
	for _, v := range os.Environ() { // (DREADS_... are options too, and not meant for this one)
		if !strings.HasPrefix(v, "DREADS_") {
			s.cmd.Env = append(s.cmd.Env, v)
		}
	}
	log, err := os.Create(filepath.Join(dir, "log"))
	if err == nil {
		defer log.Close()
		s.cmd.Stdout, s.cmd.Stderr = log, log
		if s.stdin, err = s.cmd.StdinPipe(); err == nil {
			err = s.cmd.Start()
		}
	}
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	go func() {
		s.cmd.Wait()
		close(s.ended)
	}()
	if err := s.up(10 * time.Second); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Server) up(timeout time.Duration) error {
	for end := time.Now().Add(timeout); ; {
		err := s.ping()
		if err == nil {
			return nil
		}
		select {
		case <-s.ended:
		case <-time.After(time.Millisecond):
			if time.Now().Before(end) {
				continue
			}
		}
		return fmt.Errorf("dreads did not come up: %w\n%s", err, s.Log())
	}
}

func (s *Server) ping() error {
	c, err := net.Dial("unix", s.Path)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(time.Second))
	if _, err = c.Write([]byte("PING\r\n")); err == nil {
		_, err = c.Read(make([]byte, 64)) // (whatever it says: with a password it is not PONG)
	}
	return err
}

// Options are those of a client to this server.
func (s *Server) Options() *redis.Options {
	return &redis.Options{
		Network: "unix",
		Addr:    s.Path,
		// go-redis would look up the path of the socket as the name of a host first: up to 2 s
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	}
}

// Client is a new client to this server.
func (s *Server) Client() *redis.Client { return redis.NewClient(s.Options()) }

// Flush makes it empty again, scripts and functions too: cheaper than a new one for each test.
func (s *Server) Flush() error {
	c := s.Client()
	defer c.Close()
	ctx := context.Background()
	return errors.Join(c.FlushAll(ctx).Err(), c.ScriptFlush(ctx).Err(), c.FunctionFlush(ctx).Err())
}

// Log is what it has written so far.
func (s *Server) Log() string {
	b, _ := os.ReadFile(filepath.Join(s.Dir, "log"))
	return string(b)
}

// Close ends it. Nothing of it stays.
func (s *Server) Close() {
	s.once.Do(func() {
		s.cmd.Process.Kill()
		<-s.ended
		s.stdin.Close()
		os.RemoveAll(s.Dir)
	})
}
