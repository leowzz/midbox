package mongo

import (
	"fmt"
	"strings"

	"github.com/leo/midbox/internal/core"
)

func cmdError(code int32, codeName, msg string) Doc {
	return Doc{
		{Key: "ok", Value: float64(0)},
		{Key: "errmsg", Value: msg},
		{Key: "code", Value: code},
		{Key: "codeName", Value: codeName},
	}
}

func errToCmdDoc(err error) Doc {
	if me, ok := err.(*MongoError); ok {
		return cmdError(me.Code, me.CodeName, me.Message)
	}
	return cmdError(2, "BadValue", err.Error())
}

// ExecuteCommand dispatches a MongoDB command document against the given database.
func (s *Service) ExecuteCommand(dbName string, cmdDoc Doc, remoteAddr string) (Doc, bool) {
	rt, release, ok := s.acquireRuntime()
	if !ok {
		return cmdError(91, "ShutdownInProgress", "mongo service is not running"), false
	}
	defer release()
	return s.executeCommandWithRuntime(rt, dbName, cmdDoc, remoteAddr)
}

func (s *Service) executeCommandWithRuntime(rt runtimeState, dbName string, cmdDoc Doc, remoteAddr string) (Doc, bool) {
	if dbName == "" {
		dbName = cmdDoc.String("$db", rt.defaultDB)
		if dbName == "" {
			dbName = "test"
		}
	}
	rawCmd := cmdDoc.CommandName()
	resp, ok := s.dispatchCommandWithRuntime(rt, dbName, cmdDoc, remoteAddr)
	if rt.logger.Active() {
		logCommandOutcome(rt.logger, dbName, rawCmd, cmdDoc, resp, ok)
	}
	return resp, ok
}

func logCommandOutcome(logger *core.ServiceLogger, dbName, rawCmd string, cmdDoc, resp Doc, ok bool) {
	cmdLower := strings.ToLower(rawCmd)
	if !ok {
		code := int(resp.Int64("code", 0))
		errmsg := resp.String("errmsg", "")
		coll := extractCommandCollection(rawCmd, cmdLower, cmdDoc)
		event := "command.error"
		body := errmsg
		if code == 11000 {
			event = "duplicate_key"
			body = fmt.Sprintf("duplicate key error on %s.%s", dbName, coll)
		}
		logger.WarnLimited(event, body, map[string]any{
			"db":         dbName,
			"collection": coll,
			"command":    rawCmd,
			"code":       code,
		})
		return
	}
	if cmdLower == "insert" || cmdLower == "update" {
		if weArr, hasWE := resp.Array("writeErrors"); hasWE && len(weArr) > 0 {
			coll := extractCommandCollection(rawCmd, cmdLower, cmdDoc)
			for _, rawWE := range weArr {
				weDoc, isDoc := rawWE.(Doc)
				if !isDoc {
					continue
				}
				code := int(weDoc.Int64("code", 0))
				errmsg := weDoc.String("errmsg", "")
				event := "command.error"
				body := errmsg
				if code == 11000 {
					event = "duplicate_key"
					body = fmt.Sprintf("duplicate key error on %s.%s", dbName, coll)
				}
				logger.WarnLimited(event, body, map[string]any{
					"db":         dbName,
					"collection": coll,
					"command":    rawCmd,
					"code":       code,
				})
			}
		}
	}
}

func logInspectDuplicateKey(logger *core.ServiceLogger, dbName, collName, command string, err error) {
	if !logger.Active() {
		return
	}
	if me, ok := err.(*MongoError); ok && me.Code == 11000 {
		logger.WarnLimited("duplicate_key", fmt.Sprintf("duplicate key error on %s.%s", dbName, collName), map[string]any{
			"db":         dbName,
			"collection": collName,
			"command":    command,
			"code":       int(me.Code),
		})
	}
}

func extractCommandCollection(rawCmd, cmdLower string, cmdDoc Doc) string {
	switch cmdLower {
	case "create", "drop", "collstats", "insert", "find", "update", "findandmodify",
		"delete", "count", "distinct", "aggregate", "createindexes", "listindexes", "dropindexes":
		return cmdDoc.String(rawCmd, "")
	case "getmore":
		return cmdDoc.String("collection", "")
	case "renamecollection":
		return cmdDoc.String(rawCmd, "")
	default:
		return ""
	}
}

func (s *Service) dispatchCommandWithRuntime(rt runtimeState, dbName string, cmdDoc Doc, remoteAddr string) (Doc, bool) {
	if len(cmdDoc) == 0 {
		return cmdError(2, "BadValue", "empty command document"), false
	}

	rawCmd := cmdDoc.CommandName()
	cmd := strings.ToLower(rawCmd)

	switch cmd {
	case "hello", "ismaster":
		return s.cmdHello(rt, rawCmd, cmdDoc), true
	case "ping":
		return Doc{{Key: "ok", Value: float64(1)}}, true
	case "buildinfo":
		return s.cmdBuildInfo(rt), true
	case "getparameter":
		return s.cmdGetParameter(cmdDoc), true
	case "hostinfo":
		return s.cmdHostInfo(), true
	case "whatsmyuri":
		if remoteAddr == "" {
			remoteAddr = "127.0.0.1:0"
		}
		return Doc{
			{Key: "you", Value: remoteAddr},
			{Key: "ok", Value: float64(1)},
		}, true
	case "endsessions":
		return Doc{{Key: "ok", Value: float64(1)}}, true
	case "getnonce":
		// MidBox dev mode enforces no authentication: return a static nonce for legacy clients.
		return Doc{
			{Key: "nonce", Value: "0000000000000000"},
			{Key: "ok", Value: float64(1)},
		}, true
	case "authenticate":
		// MidBox dev mode enforces no authentication: ignore credentials and succeed.
		return Doc{{Key: "ok", Value: float64(1)}}, true
	case "saslstart", "saslcontinue":
		// MidBox dev mode enforces no authentication: immediately complete SASL handshakes
		// (PLAIN, MONGODB-X509, MONGODB-AWS, GSSAPI, etc.) while ignoring supplied credentials.
		convID := cmdDoc.Int64("conversationId", 1)
		if convID <= 0 {
			convID = 1
		}
		return Doc{
			{Key: "conversationId", Value: int32(convID)},
			{Key: "done", Value: true},
			{Key: "payload", Value: Binary{Subtype: 0, Data: []byte{}}},
			{Key: "ok", Value: float64(1)},
		}, true
	case "connectionstatus":
		return Doc{
			{Key: "authInfo", Value: Doc{
				{Key: "authenticatedUsers", Value: []any{}},
				{Key: "authenticatedUserRoles", Value: []any{}},
			}},
			{Key: "ok", Value: float64(1)},
		}, true
	case "getlog":
		return Doc{
			{Key: "totalLinesWritten", Value: int32(0)},
			{Key: "log", Value: []any{}},
			{Key: "ok", Value: float64(1)},
		}, true
	case "serverstatus":
		return s.cmdServerStatus(), true

	case "listdatabases":
		return s.cmdListDatabases(rt.store, cmdDoc), true
	case "listcollections":
		return s.cmdListCollections(rt.store, dbName, cmdDoc), true
	case "create":
		return s.cmdCreate(rt.store, dbName, cmdDoc)
	case "drop":
		return s.cmdDrop(rt.store, dbName, cmdDoc)
	case "dropdatabase":
		return s.cmdDropDatabase(rt.store, dbName)
	case "renamecollection":
		return s.cmdRenameCollection(rt.store, dbName, cmdDoc)
	case "collstats":
		return s.cmdCollStats(rt.store, dbName, cmdDoc)
	case "dbstats":
		return s.cmdDBStats(rt.store, dbName), true

	case "insert":
		return s.cmdInsert(rt.store, dbName, cmdDoc)
	case "find":
		return s.cmdFind(rt.store, dbName, cmdDoc)
	case "getmore":
		return s.cmdGetMore(rt.store, cmdDoc)
	case "killcursors":
		return s.cmdKillCursors(rt.store, cmdDoc), true
	case "update":
		return s.cmdUpdate(rt.store, dbName, cmdDoc)
	case "findandmodify":
		return s.cmdFindAndModify(rt.store, dbName, cmdDoc)
	case "delete":
		return s.cmdDelete(rt.store, dbName, cmdDoc)
	case "count":
		return s.cmdCount(rt.store, dbName, cmdDoc)
	case "distinct":
		return s.cmdDistinct(rt.store, dbName, cmdDoc)
	case "aggregate":
		return s.cmdAggregate(rt.store, dbName, cmdDoc)
	case "explain":
		return s.cmdExplain(rt.store, dbName, cmdDoc)

	case "createindexes":
		return s.cmdCreateIndexes(rt.store, dbName, cmdDoc)
	case "listindexes":
		return s.cmdListIndexes(rt.store, dbName, cmdDoc)
	case "dropindexes":
		return s.cmdDropIndexes(rt.store, dbName, cmdDoc)

	default:
		return cmdError(59, "CommandNotFound", fmt.Sprintf("no such command: '%s'", rawCmd)), false
	}
}
