package main

import (
	"flag"
	"fmt"
	"os"

	"goApi/lib/sdfapi"
)

var (
	encryption    = flag.Bool("encryption", true, "encryption or decryption")
	keyID         = flag.Uint("key-id", 1, "key id")
	key           = flag.String("key", "", "key")
	inputFile     = flag.String("input-file", "", "input file to encrypt/decrypt")
	input         = flag.String("input", "", "input to encrypt/decrypt")
	algorithmType = flag.Uint("alg-type", sdfapi.FM_ALG_SM4, "algorithm type")
	workMode      = flag.Uint("work-mode", sdfapi.FM_ALGMODE_ECB, "work mode")
	iv            = flag.String("iv", "", "iv")
	resultFile    = flag.String("result-file", "", "file to write the result. empty for std output")
)

func main() {
	flag.Parse()
	var bytes []byte
	var err error
	if len(*inputFile) > 0 {
		bytes, err = os.ReadFile(*inputFile)
		if err != nil {
			panic(err)
		}
		*input = string(bytes)
	}
	if len(bytes) == 0 && len(*input) == 0 { // when decryption bytes has unreadable characters, convert to string may have 0 length
		fmt.Println("Empty input")
		return
	}
	cdcDev, err := sdfapi.OpenCpCDev()
	if err != nil {
		panic(err)
	}
	var res string
	if *encryption {
		res, err = sdfapi.FMCPCEncrypt(cdcDev, *keyID, *algorithmType, *workMode, *input, []byte(*key), *iv)
	} else {
		res, err = sdfapi.FMCPCDecrypt(cdcDev, *keyID, *algorithmType, *workMode, *input, []byte(*key), *iv)
	}
	if err != nil {
		panic(err)
	}
	if *resultFile == "" {
		fmt.Printf("result: %s\nhex: %X\n", res, res)
	} else {
		file, err := os.OpenFile(*resultFile, os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			panic(err)
		}
		_, err = file.WriteString(res)
		defer file.Close()
		if err != nil {
			panic(err)
		}
	}
}
