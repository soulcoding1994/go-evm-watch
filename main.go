package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"go-evm-watch/solidity/ERC20"
	"io"
	"log"
	"math/big"
	"net/http"
	"time"
)

type Block struct {
	Number *hexutil.Big
}

func main() {
	wssClient, _ := rpc.Dial("your url")
	httpClient, _ := ethclient.Dial("your url")
	subch := make(chan Block)
	usdcAddress := common.HexToAddress("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48")
	psmAddress := common.HexToAddress("0x0b4e03ECb66be6774c216EA9ecA3663A85eE41fd")
	usdcInstance, err := ERC20.NewERC20(usdcAddress, httpClient)
	if err != nil {
		log.Println("Error creating ERC contract instance :" + err.Error())
		return
	}
	// Ensure that subch receives the latest block.
	go func() {
		for i := 0; ; i++ {
			if i > 0 {
				time.Sleep(10 * time.Second)
			}
			subscribeBlocks(wssClient, subch)
		}
	}()

	// Print events from the subscription as they arrive.
	for block := range subch {
		//PSM 监控USDC储备余额
		balanceOfPSM, err := usdcInstance.BalanceOf(&bind.CallOpts{}, psmAddress)
		if err != nil {
			log.Println("Watch PSM BalanceOf Error: " + err.Error())
			break
		}
		if big.NewInt(8004007190759).Cmp(balanceOfPSM) > 0 {
			fmt.Println("PSM BalanceOf Error: " + balanceOfPSM.String())
			PSMAlert()
			return
		}
		fmt.Printf("latest block: %d, BalanceOf PSM: %s\r\n", block.Number.ToInt(), new(big.Int).Div(balanceOfPSM, big.NewInt(1000000)).String())

	}

}

// subscribeBlocks runs in its own goroutine and maintains
// a subscription for new blocks.
func subscribeBlocks(client *rpc.Client, subch chan Block) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Subscribe to new blocks.
	sub, err := client.EthSubscribe(ctx, subch, "newHeads")
	if err != nil {
		fmt.Println("subscribe error:", err)
		return
	}

	// The connection is established now.
	// Update the channel with the current block.
	var lastBlock Block
	err = client.CallContext(ctx, &lastBlock, "eth_getBlockByNumber", "latest", false)
	if err != nil {
		fmt.Println("can't get latest block:", err)
		return
	}
	subch <- lastBlock

	// The subscription will deliver events to the channel. Wait for the
	// subscription to end for any reason, then loop around to re-establish
	// the connection.
	fmt.Println("connection lost: ", <-sub.Err())
}

func PSMAlert() {
	// 定义请求的 URL
	url := "your url"

	// 构造请求体（JSON 格式）
	data := map[string]interface{}{
		"message":  "提取YU 储备流动性USDC不足800万美金",
		"tick":     "yu",
		"time":     "yu",
		"interval": "YU",
	}
	jsonData, err := json.Marshal(data)
	if err != nil {
		fmt.Printf("JSON 编码失败: %v\n", err)
		return
	}

	// 方法 1：使用 http.Post 快捷方式
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		fmt.Printf("发送请求失败: %v\n", err)
		return
	}
	defer resp.Body.Close()

	// 读取响应
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		fmt.Printf("读取响应失败: %v\n", err)
		return
	}
	fmt.Printf("响应状态码: %d\n", resp.StatusCode)
	fmt.Printf("响应内容: %s\n", string(body))
}
