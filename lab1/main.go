package main 

import (
	"os"
	"fmt"
	"log"
	
)

func main() {
	data, err := os.ReadFile("files/server.txt")
	if err != nil{
		log.Fatal(err)
		return 

	}
	fmt.Println(string(data))
}