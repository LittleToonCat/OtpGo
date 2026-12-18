//go:build !no_luarole

package luarole

import (
	// "otpgo/core"
	"otpgo/core"
	"otpgo/eventlogger"
	"otpgo/messagedirector"
	. "otpgo/util"
	"strconv"
	"time"

	"fmt"

	"otpgo/dc"

	lua "github.com/yuin/gopher-lua"
)

// Participant wrappers for Lua

const luaParticipantType = "participant"

func RegisterLuaParticipantType(L *lua.LState) {
	mt := L.NewTypeMetatable(luaParticipantType)
	L.SetGlobal(luaParticipantType, mt)
	// Methods
	L.SetField(mt, "__index", L.SetFuncs(L.NewTable(), ParticipantMethods))
}

func NewLuaParticipant(L *lua.LState, participant *LuaRole) *lua.LUserData {
	ud := L.NewUserData()
	ud.Value = participant
	L.SetMetatable(ud, L.GetTypeMetatable(luaParticipantType))
	return ud
}

func CheckParticipant(L *lua.LState, n int) *LuaRole {
	ud := L.CheckUserData(n)
	if participant, ok := ud.Value.(*LuaRole); ok {
		return participant
	}
	L.ArgError(n, "LuaRole expected")
	return nil
}

var ParticipantMethods = map[string]lua.LGFunction{
	"info":                         LuaInfo,
	"warn":                         LuaWarn,
	"error":                        LuaError,
	"debug":                        LuaDebug,
	"subscribeChannel":             LuaSubscribeChannel,
	"unsubscribeChannel":           LuaUnsubscribeChannel,
	"subscribeRange":               LuaSubscribeRange,
	"unsubscribeRange":             LuaUnsubscribeRange,
	"handleUpdateField":            LuaHandleUpdateField,
	"addServerHeaderWithAvatarId":  LuaAddServerHeaderWithAvatarId,
	"addServerHeaderWithAccountId": LuaAddServerHeaderWithAccountId,
	"getSender":                    LuaGetSender,
	"getAccountIdFromSender":       LuaGetAccountIdFromSender,
	"getAvatarIdFromSender":        LuaGetAvatarIdFromSender,
	"sendUpdate":                   LuaSendUpdate,
	"sendUpdateToAvatarId":         LuaSendUpdateToAvatarId,
	"sendUpdateToAccountId":        LuaSendUpdateToAccountId,
	"declareObject":                LuaDeclareObject,
	"undeclareObject":              LuaUndeclareObject,
	"queryObjectFields":            LuaQueryObjectFields,
	"setDatabaseValues":            LuaSetDatabaseValues,
	"routeDatagram":                LuaRouteDatagram,
	"writeServerEvent":             LuaWriteServerEvent,
	"createDatabaseObject":         LuaCreateDatabaseObject,
	"getDatabaseValues":            LuaGetDatabaseValues,
	"getRelatedDatabaseValues":     LuaGetRelateDatabaseValues,
	"packFieldToDatagram":          LuaPackFieldToDatagram,
	"doLater":                      LuaDoLater,
	"redisConnect":                 LuaRedisConnect,
	"redisPublish":                 LuaRedisPublish,
	"redisSubscribe":               LuaRedisSubscribe,
}

func LuaDoLater(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	seconds := float64(L.CheckNumber(2))
	callback := L.CheckFunction(3)

	sender := participant.sender
	time.AfterFunc(time.Duration(seconds*float64(time.Second)), func() {
		participant.CallLuaFunction(callback, sender)
	})
	return 0
}

func LuaInfo(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	msg := L.CheckString(2)

	participant.log.Info(msg)
	return 1
}

func LuaWarn(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	msg := L.CheckString(2)

	participant.log.Warn(msg)
	return 1
}

func LuaError(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	msg := L.CheckString(2)

	participant.log.Error(msg)
	return 1
}

func LuaDebug(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	msg := L.CheckString(2)

	participant.log.Debug(msg)
	return 1
}

func LuaSubscribeChannel(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	channel := Channel_t(L.CheckInt(2))
	participant.SubscribeChannel(channel)
	return 1
}

func LuaUnsubscribeChannel(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	channel := Channel_t(L.CheckInt(2))
	participant.UnsubscribeChannel(channel)
	return 1
}

func LuaSubscribeRange(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	min := Channel_t(L.CheckInt(2))
	max := Channel_t(L.CheckInt(3))
	participant.SubscribeRange(messagedirector.Range{Min: min, Max: max})
	return 1
}

func LuaUnsubscribeRange(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	min := Channel_t(L.CheckInt(2))
	max := Channel_t(L.CheckInt(3))
	participant.UnsubscribeRange(messagedirector.Range{Min: min, Max: max})
	return 1
}

func LuaHandleUpdateField(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	dgi := CheckDatagramIterator(L, 2)
	className := L.CheckString(3)

	participant.handleUpdateField(dgi, className)
	return 1
}

func LuaGetSender(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	L.Push(NewLuaUint64(L, uint64(participant.sender)))
	return 1
}

func LuaGetAccountIdFromSender(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	L.Push(lua.LNumber(participant.sender >> 32))
	return 1
}

func LuaGetAvatarIdFromSender(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	L.Push(lua.LNumber(participant.sender & 0xffffffff))
	return 1
}

func LuaRouteDatagram(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	dg := CheckDatagram(L, 2)
	go participant.RouteDatagram(*dg)
	return 1
}

func LuaAddServerHeaderWithAvatarId(L *lua.LState) int {
	// This exists because of Lua cannot add
	// the avatar puppet channel on its own.
	dg := CheckDatagram(L, 2)
	avatarId := L.CheckInt(3)
	sender := Channel_t(L.CheckInt(4))
	msgType := uint16(L.CheckInt(5))

	dg.AddServerHeader(Channel_t(avatarId+(1<<32)), sender, msgType)
	return 1
}

func LuaAddServerHeaderWithAccountId(L *lua.LState) int {
	// This exists because of Lua cannot add
	// the account puppet channel on its own.
	dg := CheckDatagram(L, 2)
	accountId := L.CheckInt(3)
	sender := Channel_t(L.CheckInt(4))
	msgType := uint16(L.CheckInt(5))

	dg.AddServerHeader(Channel_t(accountId+(3<<32)), sender, msgType)
	return 1
}

func LuaSendUpdate(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	doId := Doid_t(L.CheckInt(2))
	from := L.CheckInt(3)
	className := L.CheckString(4)
	fieldName := L.CheckString(5)
	v := L.Get(6)

	participant.sendUpdateToChannel(Channel_t(doId), Doid_t(from), className, fieldName, v)
	return 1
}

func LuaSendUpdateToAvatarId(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	avatarId := L.CheckInt(2)
	from := L.CheckInt(3)
	className := L.CheckString(4)
	fieldName := L.CheckString(5)
	v := L.Get(6)

	participant.sendUpdateToChannel(Channel_t(avatarId+(1<<32)), Doid_t(from), className, fieldName, v)
	return 1
}

func LuaSendUpdateToAccountId(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	accountId := L.CheckInt(2)
	from := L.CheckInt(3)
	className := L.CheckString(4)
	fieldName := L.CheckString(5)
	v := L.Get(6)

	participant.sendUpdateToChannel(Channel_t(accountId+(3<<32)), Doid_t(from), className, fieldName, v)
	return 1
}

func LuaDeclareObject(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	accountId := L.CheckInt(2)
	doId := Doid_t(L.CheckInt(3))
	clsName := L.CheckString(4)

	cls := core.DC.GetClassByName(clsName)
	if cls == nil {
		L.ArgError(4, "Class not found.")
		return 0
	}

	dg := NewDatagram()
	dg.AddServerHeader(Channel_t(accountId+(3<<32)), 0, CLIENT_AGENT_DECLARE_OBJECT)
	dg.AddDoid(doId)
	dg.AddUint16(uint16(cls.GetNumber()))
	participant.RouteDatagram(dg)
	return 1
}

func LuaUndeclareObject(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	accountId := L.CheckInt(2)
	doId := Doid_t(L.CheckInt(3))

	dg := NewDatagram()
	dg.AddServerHeader(Channel_t(accountId+(3<<32)), 0, CLIENT_AGENT_UNDECLARE_OBJECT)
	dg.AddDoid(doId)
	participant.RouteDatagram(dg)
	return 1
}

func LuaCreateDatabaseObject(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	dbChannel := Channel_t(L.CheckInt(2))
	clsName := L.CheckString(3)
	fields := L.CheckTable(4)
	objectType := L.CheckInt(5)
	from := Channel_t(L.CheckInt(6))
	callback := L.CheckFunction(7)

	cls := core.DC.GetClassByName(clsName)
	if cls == nil {
		L.ArgError(2, "Class not found.")
		return 0
	}

	senderContext := participant.sender

	packer := dc.NewDCPacker()
	defer dc.DeleteDCPacker(packer)

	packedFields := map[string][]byte{}
	// TODO: string dictionary sanity check
	fields.ForEach(func(l1, data lua.LValue) {
		name := string(l1.(lua.LString))
		field := cls.GetFieldByName(name)
		if field == nil {
			L.ArgError(3, fmt.Sprintf("Field \"%s\" not found in class \"%s\"", name, clsName))
			return
		}
		packer.BeginPack(field)
		core.PackLuaValue(packer, data)
		if !packer.EndPack() {
			L.ArgError(3, "Pack failed!")
			return
		}

		packedFields[name] = packer.GetBytes()
		packer.ClearData()
	})

	callbackFunc := func(doId Doid_t) {
		participant.CallLuaFunction(callback, senderContext, lua.LNumber(doId))
	}

	participant.createDatabaseObject(dbChannel, uint16(objectType), packedFields, from, callbackFunc)

	return 1
}

func LuaGetDatabaseValues(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	dbChannel := Channel_t(L.CheckInt(2))
	doId := Doid_t(L.CheckInt(3))
	clsName := L.CheckString(4)
	fieldsTable := L.CheckTable(5)
	from := Channel_t(L.CheckInt(6))
	callback := L.CheckFunction(7)

	cls := core.DC.GetClassByName(clsName)
	if cls == nil {
		L.ArgError(3, "Class not found.")
		return 0
	}

	fields := make([]string, 0)
	fieldsTable.ForEach(func(_, l2 lua.LValue) {
		fieldName := l2.(lua.LString)
		fields = append(fields, string(fieldName))
	})

	senderContext := participant.sender

	callbackFunc := func(dbDoId Doid_t, dgi *DatagramIterator) {
		if doId != dbDoId {
			participant.log.Warnf("Got GetStoredValues for wrong ID! Got: %d.  Expecting: %d", dbDoId, doId)
			participant.CallLuaFunction(callback, senderContext, lua.LFalse, lua.LNil)
			return
		}

		count := dgi.ReadUint16()
		fields := make([]string, count)
		for i := uint16(0); i < count; i++ {
			fields[i] = dgi.ReadString()
		}

		code := dgi.ReadUint8()
		if code > 0 {
			participant.log.Warnf("GetStoredValues returned error code %d", code)
			participant.CallLuaFunction(callback, senderContext, lua.LFalse, lua.LNil)
			return
		}

		packedValues := make([][]byte, count)
		hasValue := map[string]bool{}
		for i := uint16(0); i < count; i++ {
			packedValues[i] = dgi.ReadBlob()
			hasValue[fields[i]] = dgi.ReadBool()
			if !hasValue[fields[i]] {
				participant.log.Debugf("GetStoredValues: Data for field \"%s\" not found", fields[i])
			}
		}

		fieldTable := L.NewTable()
		unpacker := dc.NewDCPacker()
		defer dc.DeleteDCPacker(unpacker)

		for i := uint16(0); i < count; i++ {
			field := fields[i]
			found := hasValue[field]

			dcField := cls.GetFieldByName(field)
			if dcField == nil {
				participant.log.Warnf("GetStoredValues: Field \"%s\" does not exist for class \"%s\"", field, clsName)
				continue
			}

			if found {
				data := packedValues[i]
				// Validate that the data is correct
				if !dcField.ValidateRanges(data) {
					participant.log.Errorf("GetStoredValues: Received invalid data for field \"%s\"!\n%s", field, DumpBytes(data))
					continue
				}

				unpacker.SetUnpackData(data)
				unpacker.BeginUnpack(dcField)
				fieldTable.RawSetString(fields[i], core.UnpackDataToLuaValue(unpacker, L))
				unpacker.EndUnpack()

			}
		}
		participant.CallLuaFunction(callback, senderContext, lua.LNumber(doId), lua.LTrue, fieldTable)
	}

	participant.getDatabaseValues(dbChannel, doId, fields, from, callbackFunc)
	return 1
}

func LuaGetRelateDatabaseValues(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	dbChannel := Channel_t(L.CheckNumber(2))
	from := Channel_t(L.CheckNumber(3))

	var parentDoId Doid_t
	var parentClsName string
	var parentFieldsTable *lua.LTable
	var parentRelationField string
	var targetClsName string
	var targetFieldsTable *lua.LTable
	var callbackFunc *lua.LFunction

	if L.GetTop() == 9 {
		// participant:getRelatedDatabaseValues(dbChannel, from, parentId, "parentName", {"parentFieldsTable"}, "targetName", {"targetFieldsTable"})
		parentDoId = Doid_t(L.CheckInt(4))
		parentClsName = L.CheckString(5)
		parentFieldsTable = L.CheckTable(6)
		parentRelationField = parentFieldsTable.RawGetInt(1).String()
		targetClsName = L.CheckString(7)
		targetFieldsTable = L.CheckTable(8)
		callbackFunc = L.CheckFunction(9)
	} else {
		// participant:getRelatedDatabaseValues(dbChannel, from, parentId, "parentName", {"parentFieldsTable"}, "relationField" "targetName", {"targetFieldsTable"})
		parentDoId = Doid_t(L.CheckInt(4))
		parentClsName = L.CheckString(5)
		parentFieldsTable = L.CheckTable(6)
		parentRelationField = L.CheckString(7)
		targetClsName = L.CheckString(8)
		targetFieldsTable = L.CheckTable(9)
		callbackFunc = L.CheckFunction(10)
	}

	senderContext := participant.sender

	parentCls := core.DC.GetClassByName(parentClsName)
	if parentCls == nil {
		L.ArgError(3, "Parent Class not found.")
		return 0
	}

	targetCls := core.DC.GetClassByName(targetClsName)
	if targetCls == nil {
		L.ArgError(5, "Target Class not found.")
		return 0
	}

	parentFields := make([]string, 0)
	parentFieldsTable.ForEach(func(_, l2 lua.LValue) {
		fieldName := l2.(lua.LString)
		parentFields = append(parentFields, string(fieldName))
	})

	targetFields := make([]string, 0)
	targetFieldsTable.ForEach(func(_, l2 lua.LValue) {
		fieldName := l2.(lua.LString)
		targetFields = append(targetFields, string(fieldName))
	})

	participant.getRelatedDatabaseValues(dbChannel, from, parentDoId, parentFields, parentRelationField, targetClsName, targetFields, func(dgi *DatagramIterator) {
		code := dgi.ReadUint8()
		if code != 0 {
			participant.CallLuaFunction(callbackFunc, senderContext, lua.LFalse)
		}

		parentFieldCount := dgi.ReadUint16()
		parentFields := make([]string, parentFieldCount)
		for i := range parentFieldCount {
			parentFields[i] = dgi.ReadString()
		}

		packedParentValues := make([][]byte, parentFieldCount)
		parentHasValue := map[string]bool{}
		for i := range parentFieldCount {
			packedParentValues[i] = dgi.ReadBlob()
			parentHasValue[parentFields[i]] = dgi.ReadBool()
			if !parentHasValue[parentFields[i]] {
				participant.log.Debugf("GetRelatedValues: Data for field \"%s\" not found", parentFields[i])
			}
		}

		childFieldCount := dgi.ReadUint16()
		childFields := make([]string, childFieldCount)
		for i := range childFieldCount {
			childFields[i] = dgi.ReadString()
		}

		childPackedValueCount := dgi.ReadUint16()
		childIds := make([]Doid_t, childPackedValueCount)
		childIdToPackedValues := map[Doid_t][][]byte{}
		childIdToHasValue := map[Doid_t]map[string]bool{}

		for i := range childPackedValueCount {
			childId := dgi.ReadDoid()
			childIds[i] = childId
			childIdToPackedValues[childId] = make([][]byte, childFieldCount)
			for i := range childFieldCount {
				childIdToPackedValues[childId][i] = dgi.ReadBlob()
				if childIdToHasValue[childId] == nil {
					childIdToHasValue[childId] = map[string]bool{}
				}
				childIdToHasValue[childId][childFields[i]] = dgi.ReadBool()
			}

		}

		parentFieldTable := L.NewTable()
		childIdsTable := L.NewTable()
		childIdToFieldTable := L.NewTable()

		for _, childId := range childIds {
			childIdsTable.Append(lua.LNumber(childId))
		}

		unpacker := dc.NewDCPacker()
		defer dc.DeleteDCPacker(unpacker)

		for i := range parentFieldCount {
			field := parentFields[i]
			found := parentHasValue[field]

			dcField := parentCls.GetFieldByName(field)
			if dcField == nil {
				participant.log.Warnf("GetRelatedValues: Field \"%s\" does not exist for parent class \"%s\"", field, parentClsName)
				continue
			}

			if found {
				data := packedParentValues[i]
				// Validate that the data is correct
				if !dcField.ValidateRanges(data) {
					participant.log.Errorf("GetRelatedValues: Received invalid data for parent field \"%s\"!\n%s", field, DumpBytes(data))
					continue
				}

				unpacker.SetUnpackData(data)
				unpacker.BeginUnpack(dcField)
				parentFieldTable.RawSetString(parentFields[i], core.UnpackDataToLuaValue(unpacker, L))
				unpacker.EndUnpack()
			}
		}

		for _, childId := range childIds {
			fieldTable := L.NewTable()
			for i := range childFieldCount {
				field := childFields[i]
				found := childIdToHasValue[childId][field]

				dcField := targetCls.GetFieldByName(field)
				if dcField == nil {
					participant.log.Warnf("GetRelatedValues: Field \"%s\" does not exist for target class \"%s\"", field, targetClsName)
					continue
				}

				if found {
					data := childIdToPackedValues[childId][i]
					if !dcField.ValidateRanges(data) {
						participant.log.Errorf("GetRelatedValues: Received invalid data for target field \"%s\"!\n%s", field, DumpBytes(data))
						continue
					}

					unpacker.SetUnpackData(data)
					unpacker.BeginUnpack(dcField)
					fieldTable.RawSetString(childFields[i], core.UnpackDataToLuaValue(unpacker, L))
					unpacker.EndUnpack()
				}
				childIdToFieldTable.RawSetInt(int(childId), fieldTable)
			}
		}
		participant.CallLuaFunction(callbackFunc, senderContext, lua.LTrue, parentFieldTable, childIdsTable, childIdToFieldTable)
	})
	return 1
}

func LuaQueryObjectFields(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	doId := Doid_t(L.CheckInt(2))
	clsName := L.CheckString(3)
	fieldsTable := L.CheckTable(4)
	from := Channel_t(L.CheckInt(5))
	callback := L.CheckFunction(6)

	senderContext := participant.sender

	cls := core.DC.GetClassByName(clsName)
	if cls == nil {
		L.ArgError(3, "Class not found.")
		return 0
	}

	fields := make([]string, 0)
	fieldsTable.ForEach(func(_, l2 lua.LValue) {
		fieldName := l2.(lua.LString)
		fields = append(fields, string(fieldName))
	})

	var fieldIds []uint16
	for _, fieldName := range fields {
		field := cls.GetFieldByName(fieldName)
		if field == nil {
			participant.log.Warnf("queryObjectFields: Class \"%s\" does not have field \"%s\"!", clsName, fieldName)
			continue
		}
		fieldIds = append(fieldIds, uint16(field.GetNumber()))
	}

	if len(fieldIds) == 0 {
		participant.log.Warnf("queryObjectFields: Nothing to do for class \"%s\"!", clsName)
		participant.CallLuaFunction(callback, senderContext, lua.LNumber(doId), lua.LTrue, participant.L.NewTable())
		return 1
	}

	callbackFunc := func(dgi *DatagramIterator) {
		success := dgi.ReadBool()
		if !success {
			participant.log.Warnf("QueryFieldsResp returned unsuccessful for ID %d!", doId)
			participant.CallLuaFunction(callback, senderContext, lua.LNumber(doId), lua.LBool(success), lua.LNil)
			return
		}

		fieldTable := participant.L.NewTable()

		packedData := dgi.ReadRemainder()

		unpacker := dc.NewDCPacker()
		defer dc.DeleteDCPacker(unpacker)

		unpacker.SetUnpackData(packedData)
		found := 0
		for unpacker.GetNumUnpackedBytes() < len(packedData) {
			fieldId := unpacker.RawUnpackUint16()
			field := cls.GetFieldByIndex(int(fieldId))
			if field == nil {
				participant.log.Warnf("queryObjectFields: Unknown field %d for class \"%s\"!", fieldId, clsName)
				break
			}
			unpacker.BeginUnpack(field)
			lValue := core.UnpackDataToLuaValue(unpacker, participant.L)
			if !unpacker.EndUnpack() {
				participant.log.Warnf("queryObjectFields: Unable to unpack field \"%s\"!\n%s", field.GetName(), DumpUnpacker(unpacker))
				break
			}
			fieldTable.RawSetString(field.GetName(), lValue)
			found++
		}
		participant.log.Debugf("queryObjectFields: Found %d fields for %s(%d)", found, clsName, doId)

		participant.CallLuaFunction(callback, senderContext, lua.LNumber(doId), lua.LTrue, fieldTable)
	}

	context := participant.queryContextMap.Set(participant.context.Add(1), callbackFunc, true)
	defer participant.queryContextMap.Unlock()

	dg := NewDatagram()
	dg.AddServerHeader(Channel_t(doId), from, STATESERVER_OBJECT_QUERY_FIELDS)
	dg.AddDoid(doId)
	dg.AddUint32(context)
	for _, fieldId := range fieldIds {
		dg.AddUint16(fieldId)
	}
	participant.RouteDatagram(dg)
	return 1
}

func LuaSetDatabaseValues(L *lua.LState) int {
	participant := CheckParticipant(L, 1)
	doId := Doid_t(L.CheckInt(2))
	dbChannel := Channel_t(L.CheckInt(3))
	clsName := L.CheckString(4)
	fields := L.CheckTable(5)

	cls := core.DC.GetClassByName(clsName)
	if cls == nil {
		L.ArgError(2, "Class not found.")
		return 0
	}

	packer := dc.NewDCPacker()
	defer dc.DeleteDCPacker(packer)

	packedFields := map[string][]byte{}
	// TODO: string dictionary sanity check
	fields.ForEach(func(l1, data lua.LValue) {
		name := string(l1.(lua.LString))
		field := cls.GetFieldByName(name)
		if field == nil {
			L.ArgError(3, fmt.Sprintf("Field \"%s\" not found in class \"%s\"", name, clsName))
			return
		}
		packer.BeginPack(field)
		core.PackLuaValue(packer, data)
		if !packer.EndPack() {
			L.ArgError(3, "Pack failed!")
			return
		}

		packedFields[name] = packer.GetBytes()
		packer.ClearData()
	})

	participant.setDatabaseValues(doId, dbChannel, packedFields)

	return 1
}

func LuaWriteServerEvent(L *lua.LState) int {
	eventType := L.CheckString(2)
	serverName := L.CheckString(3)
	channel := CheckUint64(L, 4)
	description := L.CheckString(5)

	event := eventlogger.NewLoggedEvent(eventType, serverName, strconv.FormatUint(channel, 10), description)
	event.Send()

	return 1
}

func LuaPackFieldToDatagram(L *lua.LState) int {
	dg := CheckDatagram(L, 2)
	clsName := L.CheckString(3)
	fieldName := L.CheckString(4)
	value := L.Get(5)
	includeFieldId := L.CheckBool(6)
	includeLength := false
	if L.GetTop() == 7 {
		includeLength = L.CheckBool(7)
	}

	cls := core.DC.GetClassByName(clsName)
	if cls == nil {
		L.ArgError(3, "Class not found.")
		return 0
	}

	packer := dc.NewDCPacker()
	defer dc.DeleteDCPacker(packer)

	field := cls.GetFieldByName(fieldName)
	if field == nil {
		L.ArgError(4, fmt.Sprintf("Field \"%s\" not found in class \"%s\"", fieldName, clsName))
		return 0
	}
	packer.BeginPack(field)
	core.PackLuaValue(packer, value)
	if !packer.EndPack() {
		L.ArgError(5, "Pack failed!")
		return 0
	}

	packedData := packer.GetBytes()

	if includeFieldId {
		dg.AddUint16(uint16(field.GetNumber()))
	}
	if includeLength {
		dg.AddUint16(uint16(len(packedData)))
	}
	dg.AddData(packedData)
	return 1
}
