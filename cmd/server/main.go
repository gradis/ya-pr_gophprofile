// Command server starts the GophProfile server.
package main

import (
	"github.com/gradis/ya-pr_gophprofile/internal/avatar"
	"log"
)

func main() { log.Fatal(avatar.Run(false)) }
