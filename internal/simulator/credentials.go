package simulator

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

type Credential struct {
	ID   string `json:"id"`
	Key  string `json:"key"`
	Role string `json:"role"`
}

type credentialsFile struct {
	Credentials []Credential `json:"credentials"`
}

func GenerateCredentials(path string, count int) error {
	if count < 1 || count > 256 {
		return errors.New("client count must be between 1 and 256")
	}
	file := credentialsFile{Credentials: make([]Credential, 0, count+1)}
	for i := 0; i <= count; i++ {
		var key [32]byte
		if _, err := rand.Read(key[:]); err != nil {
			return fmt.Errorf("generate key: %w", err)
		}
		entry := Credential{ID: fmt.Sprintf("demo-writer-%03d", i+1), Role: "writer", Key: hex.EncodeToString(key[:])}
		if i == count {
			entry.ID, entry.Role = "demo-reader", "reader"
		}
		file.Credentials = append(file.Credentials, entry)
	}
	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return fmt.Errorf("encode credentials: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create credentials file: %w", err)
	}
	_, writeErr := f.Write(append(data, '\n'))
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		if removeErr := os.Remove(path); removeErr != nil {
			return fmt.Errorf("write credentials: %v; cleanup: %w", errors.Join(writeErr, closeErr), removeErr)
		}
		return fmt.Errorf("write credentials: %w", errors.Join(writeErr, closeErr))
	}
	return nil
}

func LoadCredentials(path string) ([]Credential, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open credentials: %w", err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
	if err != nil {
		return nil, fmt.Errorf("read credentials: %w", err)
	}
	if len(data) > 1<<20 {
		return nil, errors.New("credentials file exceeds 1 MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var file credentialsFile
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("decode credentials: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("credentials contain trailing data")
	}
	seenIDs := make(map[string]bool)
	seenKeys := make(map[string]bool)
	writers := make([]Credential, 0)
	for _, entry := range file.Credentials {
		if entry.ID == "" || len(entry.ID) > 128 || strings.TrimSpace(entry.ID) != entry.ID ||
			(entry.Role != "reader" && entry.Role != "writer") || len(entry.Key) < 32 || len(entry.Key) > 512 ||
			strings.ContainsAny(entry.Key, " \t\r\n") || seenIDs[entry.Role+"\x00"+entry.ID] || seenKeys[entry.Key] {
			return nil, errors.New("invalid or duplicate credential")
		}
		seenIDs[entry.Role+"\x00"+entry.ID] = true
		seenKeys[entry.Key] = true
		if entry.Role == "writer" {
			writers = append(writers, entry)
		}
	}
	if len(writers) == 0 || len(writers) > 256 {
		return nil, errors.New("credentials must contain 1 to 256 writers")
	}
	return writers, nil
}
