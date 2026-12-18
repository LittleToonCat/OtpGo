//go:build !no_luarole

package luarole

import (
	"context"
	"otpgo/core"
	"time"

	"github.com/redis/go-redis/v9"
	lua "github.com/yuin/gopher-lua"
)

func LuaRedisConnect(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	addr := L.CheckString(2)
	password := L.OptString(3, "")
	db := L.OptInt(4, 0)

	if participant.redisClient != nil {
		_ = participant.redisClient.Close()
	}

	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		L.Push(lua.LBool(false))
		L.Push(lua.LString(err.Error()))
		return 2
	}

	participant.redisClient = client
	L.Push(lua.LBool(true))
	return 1
}

func LuaRedisPublish(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	channel := L.CheckString(2)
	message := L.CheckString(3)

	if participant.redisClient == nil {
		L.Push(lua.LBool(false))
		L.Push(lua.LString("redis client not connected"))
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := participant.redisClient.Publish(ctx, channel, message).Err(); err != nil {
		L.Push(lua.LBool(false))
		L.Push(lua.LString(err.Error()))
		return 2
	}

	L.Push(lua.LBool(true))
	return 1
}

func LuaRedisSubscribe(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	channel := L.CheckString(2)
	callback := L.CheckFunction(3)

	if participant.redisClient == nil {
		L.Push(lua.LBool(false))
		L.Push(lua.LString("redis client not connected"))
		return 2
	}

	pubsub := participant.redisClient.Subscribe(context.Background(), channel)
	ch := pubsub.Channel()

	go func() {
		defer pubsub.Close()
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				participant.CallLuaFunction(callback, 0, lua.LString(msg.Channel), lua.LString(msg.Payload))
			case <-core.StopChan:
				return
			}
		}
	}()

	L.Push(lua.LBool(true))
	return 1
}
