// Command dacq queues heavy commands started by coding agents.
package main

import (
	"os"

	"github.com/Danielw412/dacq/internal/cli"
)

func main() { os.Exit(cli.Main(os.Args[1:])) }
