package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"os"
)

type KafkaRequestHeaderV2 struct {
	RequestApiKey     int16
	RequestApiVersion int16
	CorrelationID     int32
	ClientID          string
	TagBuffer         byte
}

type CompactString struct {
	Length byte
	Value  string
}

type KafkaApiVersionsRequestBodyV4 struct {
	ClientID              string
	ClientSoftwareVersion string
	TagBuffer             byte
}

type KafkaResponseHeaderV0 struct {
	CorrelationID int32
}

type KafkaApiVersion struct {
	ApiKey                 int16
	MinSupportedApiVersion int16
	MaxSupportedApiVersion int16
	TagBuffer              byte
}

type KafkaApiVersionsResponseBodyV4 struct {
	ErrorCode    int16
	ApiVersions  []KafkaApiVersion
	ThrottleTime int32
	TagBuffer    byte
}

type KafkaApiVersionsResponseMessage struct {
	MessageSize int32
	Header      KafkaResponseHeaderV0
	Body        KafkaApiVersionsResponseBodyV4
}

type KafkaApiVersionsRequestMessage struct {
	MessageSize int32
	Header      KafkaRequestHeaderV2
	Body        KafkaApiVersionsRequestBodyV4
}

var MAX_REQUEST_SIZE = 1024 * 1024 // 1MB

func (k *KafkaApiVersionsResponseMessage) Write() ([]byte, error) {
	buf := new(bytes.Buffer)
	if err := binary.Write(buf, binary.BigEndian, k.Header.CorrelationID); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, binary.BigEndian, k.Body.ErrorCode); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, binary.BigEndian, int8(len(k.Body.ApiVersions)+1)); err != nil {
		return nil, err
	}
	for _, apiVersion := range k.Body.ApiVersions {
		if err := binary.Write(buf, binary.BigEndian, apiVersion.ApiKey); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, apiVersion.MinSupportedApiVersion); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, apiVersion.MaxSupportedApiVersion); err != nil {
			return nil, err
		}
		if err := binary.Write(buf, binary.BigEndian, apiVersion.TagBuffer); err != nil {
			return nil, err
		}
	}
	if err := binary.Write(buf, binary.BigEndian, k.Body.ThrottleTime); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, binary.BigEndian, k.Body.TagBuffer); err != nil {
		return nil, err
	}
	message := buf.Bytes()

	final := new(bytes.Buffer)
	if err := binary.Write(final, binary.BigEndian, int32(len(message))); err != nil {
		return nil, err
	}
	final.Write(message)

	return final.Bytes(), nil
}

func (kr *KafkaApiVersionsRequestMessage) Read(r io.Reader) error {
	if err := binary.Read(r, binary.BigEndian, &kr.MessageSize); err != nil {
		return fmt.Errorf("reading message size: %w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &kr.Header.RequestApiKey); err != nil {
		return fmt.Errorf("reading request API key: %w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &kr.Header.RequestApiVersion); err != nil {
		return fmt.Errorf("reading request API version: %w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &kr.Header.CorrelationID); err != nil {
		return fmt.Errorf("reading correlation ID: %w", err)
	}

	var clientIdLen int16
	if err := binary.Read(r, binary.BigEndian, &clientIdLen); err != nil {
		return fmt.Errorf("reading client ID length: %w", err)
	}
	clientId := make([]byte, clientIdLen)
	if _, err := io.ReadFull(r, clientId); err != nil {
		return fmt.Errorf("reading client ID: %w", err)
	}
	kr.Header.ClientID = string(clientId)

	if err := binary.Read(r, binary.BigEndian, &kr.Header.TagBuffer); err != nil {
		return fmt.Errorf("reading tag buffer: %w", err)
	}

	var bodyClientIdLen int8
	if err := binary.Read(r, binary.BigEndian, &bodyClientIdLen); err != nil {
		return fmt.Errorf("reading body client ID length: %w", err)
	}
	bodyClientId := make([]byte, bodyClientIdLen-1)
	if _, err := io.ReadFull(r, bodyClientId); err != nil {
		return fmt.Errorf("reading body client ID: %w", err)
	}

	var bodyClientSoftwareVersionLength int8
	if err := binary.Read(r, binary.BigEndian, &bodyClientSoftwareVersionLength); err != nil {
		return fmt.Errorf("reading body client software version length: %w", err)
	}
	bodyClientSoftwareVersion := make([]byte, bodyClientSoftwareVersionLength-1)
	if _, err := io.ReadFull(r, bodyClientSoftwareVersion); err != nil {
		return fmt.Errorf("reading body client software version: %w", err)
	}

	var bodyTagBuffer byte
	if err := binary.Read(r, binary.BigEndian, &bodyTagBuffer); err != nil {
		return fmt.Errorf("reading body tag buffer: %w", err)
	}

	kr.Body = KafkaApiVersionsRequestBodyV4{
		ClientID:              string(bodyClientId),
		ClientSoftwareVersion: string(bodyClientSoftwareVersion),
		TagBuffer:             bodyTagBuffer,
	}

	return nil
}

func main() {
	fmt.Println("Logs from your program will appear here!")

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
			continue
		}
		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	for {
		var kafkaRequestVersions KafkaApiVersionsRequestMessage
		err := kafkaRequestVersions.Read(conn)
		if err != nil {
			panic(err)
		}

		kafkaResponseVersions := KafkaApiVersionsResponseMessage{
			Header: KafkaResponseHeaderV0{
				CorrelationID: kafkaRequestVersions.Header.CorrelationID,
			},
			Body: KafkaApiVersionsResponseBodyV4{
				ErrorCode: 0,
				ApiVersions: []KafkaApiVersion{
					{
						ApiKey:                 18,
						MinSupportedApiVersion: 0,
						MaxSupportedApiVersion: 4,
						TagBuffer:              0,
					},
					// {
					// 	ApiKey:                 1,
					// 	MinSupportedApiVersion: 0,
					// 	MaxSupportedApiVersion: 17,
					// 	TagBuffer:              0,
					// }, - fetch api version
					{
						ApiKey:                 75,
						MinSupportedApiVersion: 0,
						MaxSupportedApiVersion: 0,
						TagBuffer:              0,
					},
				},
				ThrottleTime: 0,
				TagBuffer:    0,
			},
		}

		if kafkaRequestVersions.Header.RequestApiVersion > 4 || kafkaRequestVersions.Header.RequestApiVersion < 0 {
			kafkaResponseVersions.Body.ErrorCode = 35
		}

		encodedResponse, err := kafkaResponseVersions.Write()
		if err != nil {
			panic(err)
		}

		fmt.Printf("[DEBUG] Got request: %+v\n", kafkaRequestVersions)
		fmt.Printf("[DEBUG] Sending response: %x\n", hex.EncodeToString(encodedResponse))
		fmt.Printf("[DEBUG] Response: %+v\n", kafkaResponseVersions)

		conn.Write(encodedResponse)
	}
}
