package s3test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	accessKey  = "qfs_demo_access_key"
	secretKey  = "qfs_demo_long_enough_secret_key"
	testRegion = "us-east-1"
)

// RunningEnv is set along with the AWS variables that point to a test
// server. Its presence tells the test suite to use that server.
const RunningEnv = "QFS_TEST_SERVER_RUNNING"

type EnvVar struct {
	Key string
	Val string
}

type S3Test struct {
	serverCmd *exec.Cmd
	serverDir string
	env       []EnvVar
}

func New() (*S3Test, error) {
	if _, err := exec.LookPath("weed"); err != nil {
		return nil, errors.New("'weed' was not found in path")
	}
	return &S3Test{}, nil
}

func unusedPort() int {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(fmt.Sprintf("listen: %v", err))
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	return port
}

func (s *S3Test) SetEnvironmentVariables() {
	for _, v := range s.env {
		if err := os.Setenv(v.Key, v.Val); err != nil {
			panic(err.Error())
		}
	}
}

// Start starts a test server. Call SetEnvironmentVariables or Env to
// direct AWS clients to it.
func (s *S3Test) Start() error {
	serverDir, err := os.MkdirTemp("", "qfs-s3-test")
	if err != nil {
		return err
	}
	s.serverDir = serverDir
	s3Port := unusedPort()
	s.env = []EnvVar{
		{Key: "AWS_ACCESS_KEY_ID", Val: accessKey},
		{Key: "AWS_SECRET_ACCESS_KEY", Val: secretKey},
		{Key: "AWS_REGION", Val: testRegion},
		{Key: "AWS_ENDPOINT_URL", Val: fmt.Sprintf("http://localhost:%v", s3Port)},
		{Key: RunningEnv, Val: "1"},
	}
	cmd := exec.Command(
		"env",
		"AWS_ACCESS_KEY_ID="+accessKey,
		"AWS_SECRET_ACCESS_KEY="+secretKey,
		"weed",
		"mini",
		fmt.Sprintf("-s3.port=%d", s3Port),
		"-dir="+serverDir,
	)
	err = cmd.Start()
	if err != nil {
		return err
	}
	s.serverCmd = cmd
	tries := 0
	for {
		_, err = net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", s3Port))
		if err == nil {
			break
		}
		if tries >= 20 {
			panic("timed out waiting for SeaweedFS")
		}
		tries++
		time.Sleep(500 * time.Millisecond)
	}
	return nil
}

// Stop stops the server.
func (s *S3Test) Stop() error {
	return s.serverStop()
}

func (s *S3Test) serverStop() error {
	if s.serverCmd != nil {
		_ = s.serverCmd.Process.Kill()
		_ = s.serverCmd.Wait()
	}
	if s.serverDir != "" {
		_ = os.RemoveAll(s.serverDir)
	}
	return nil
}

func (s *S3Test) Env() string {
	var env strings.Builder
	for _, v := range s.env {
		fmt.Fprintf(&env, "export %s=%s\n", v.Key, v.Val)
	}
	return env.String()
}
