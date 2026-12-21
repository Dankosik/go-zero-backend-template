package main

import "os"

func Allowed() bool {
	access, err := os.ReadFile("/run/notes/access")
	return err == nil && string(access) == "allow"
}
