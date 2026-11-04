package main 

import (
	"os"
	"fmt"
	"log"
	"net/http"
	
)
// Defines a function called getRoot that handles incoming HTTP requests.
func getRoot(w http.ResponseWriter, r *http.Request){
	data, err := os.ReadFile("files/server.txt")
	if err != nil{
		fmt.Println("error")

	}
	w.Write(data)
}
func main(){
	// Registers the root URL path ("/") and connects it to the getRoot handler function.
	http.HandleFunc("/", getRoot)
	//os.Getenv Gets an environment variable
	port := os.Getenv("PORT")
	if port == ""{
		log.Fatal("PORT environment variable is not set")
		return

	}
	fmt.Printf("Server running at http://localhost:%s\n", port)
	// The function blocks and waits for incoming HTTP requests.
	err := http.ListenAndServe(":"+port, nil)
	
	// Checks whether the server encountered an error while starting or running.
	if err != nil {
		log.Fatal(err)
	}
}