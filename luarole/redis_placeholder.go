//go:build !no_luarole && no_redis

package luarole

import (
	lua "github.com/yuin/gopher-lua"
)

func LuaRedisConnect(L *lua.LState) int {
	L.Push(lua.LBool(false))
	L.Push(lua.LString("Redis support was omitted from this build (no_redis)."))
	return 2
}

func LuaRedisPublish(L *lua.LState) int {
	L.Push(lua.LBool(false))
	L.Push(lua.LString("Redis support was omitted from this build (no_redis)."))
	return 2
}

func LuaRedisSubscribe(L *lua.LState) int {
	L.Push(lua.LBool(false))
	L.Push(lua.LString("Redis support was omitted from this build (no_redis)."))
	return 2
}
