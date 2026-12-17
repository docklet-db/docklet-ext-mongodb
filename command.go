package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ParsedCommand represents a structured `@...` or interactive MongoDB command.
type ParsedCommand struct {
	Verb       string
	DB         string
	Collection string
	Filter     bson.D
	Sort       bson.D
	Projection bson.D
	Document   bson.D
	Update     bson.D
	Pipeline   []bson.D
	RawCmd     bson.D
	Skip       int64
	Limit      int64
	Many       bool
	IndexName  string
	Unique     bool
	IsMutation bool
}

var readOnlyRunCommands = map[string]bool{
	"ping":             true,
	"hello":            true,
	"ismaster":         true,
	"buildinfo":        true,
	"serverstatus":     true,
	"listdatabases":    true,
	"listcollections":  true,
	"listindexes":      true,
	"collstats":        true,
	"dbstats":          true,
	"count":            true,
	"find":             true,
	"distinct":         true,
	"explain":          true,
	"connectionstatus": true,
	"currentop":        true,
	"hostinfo":         true,
	"whatsmyuri":       true,
}

func parseBsonDoc(raw json.RawMessage) (bson.D, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed == "{}" {
		return bson.D{}, nil
	}
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(trimmed), false, &doc); err != nil {
		return nil, fmt.Errorf("JSON / Extended JSON 解析失败: %w", err)
	}
	if doc == nil {
		return bson.D{}, nil
	}
	return doc, nil
}

func parseBsonDocString(src string) (bson.D, error) {
	trimmed := strings.TrimSpace(src)
	if trimmed == "" || trimmed == "{}" {
		return bson.D{}, nil
	}
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(trimmed), false, &doc); err != nil {
		return nil, fmt.Errorf("JSON / Extended JSON 解析失败: %w", err)
	}
	if doc == nil {
		return bson.D{}, nil
	}
	return doc, nil
}

func parseBsonPipeline(raw json.RawMessage) ([]bson.D, bool, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed == "[]" {
		return []bson.D{}, false, nil
	}
	var elems []json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &elems); err != nil {
		return nil, false, fmt.Errorf("聚合管道必须是 JSON 数组: %w", err)
	}
	out := make([]bson.D, 0, len(elems))
	mutates := false
	for i, elem := range elems {
		stage, err := parseBsonDoc(elem)
		if err != nil {
			return nil, false, fmt.Errorf("第 %d 个聚合阶段无效: %w", i+1, err)
		}
		for _, kv := range stage {
			if kv.Key == "$out" || kv.Key == "$merge" {
				mutates = true
			}
		}
		out = append(out, stage)
	}
	return out, mutates, nil
}

func pipelineHasMutatingStage(pipeline []bson.D) bool {
	for _, stage := range pipeline {
		for _, kv := range stage {
			if kv.Key == "$out" || kv.Key == "$merge" {
				return true
			}
		}
	}
	return false
}

// ParseMongoCommand parses either Docklet's structured `@VERB <json>` calls or
// interactive mongosh-like commands (`show dbs`, `use app`, `db.users.find({...})`,
// or raw JSON database commands like `{"ping": 1}`).
func ParseMongoCommand(input string, defaultDB string) (*ParsedCommand, error) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return nil, queryError("命令为空")
	}
	// Strip optional leading single-line comments (`// ...`)
	for strings.HasPrefix(trimmed, "//") {
		if idx := strings.IndexByte(trimmed, '\n'); idx >= 0 {
			trimmed = strings.TrimSpace(trimmed[idx+1:])
		} else {
			return nil, queryError("命令为空")
		}
	}
	trimmed = strings.TrimSuffix(trimmed, ";")
	trimmed = strings.TrimSpace(trimmed)

	if strings.HasPrefix(trimmed, "@") {
		return parseStructuredCommand(trimmed, defaultDB)
	}

	lower := strings.ToLower(trimmed)
	if lower == "show dbs" || lower == "show databases" {
		return &ParsedCommand{Verb: "SHOW_DBS", IsMutation: false}, nil
	}
	if lower == "show collections" || lower == "show tables" {
		return &ParsedCommand{Verb: "SHOW_COLLECTIONS", DB: defaultDB, IsMutation: false}, nil
	}
	if strings.HasPrefix(lower, "use ") {
		dbName := strings.TrimSpace(trimmed[4:])
		if dbName == "" {
			return nil, queryError("use 命令缺少数据库名")
		}
		return &ParsedCommand{Verb: "USE", DB: dbName, IsMutation: false}, nil
	}

	if strings.HasPrefix(trimmed, "{") {
		doc, err := parseBsonDocString(trimmed)
		if err != nil {
			return nil, queryError(err.Error())
		}
		if len(doc) == 0 {
			return nil, queryError("数据库命令对象不能为空")
		}
		firstKey := strings.ToLower(doc[0].Key)
		isMut := !readOnlyRunCommands[firstKey]
		return &ParsedCommand{
			Verb:       "RUN_COMMAND",
			DB:         defaultDB,
			RawCmd:     doc,
			IsMutation: isMut,
		}, nil
	}

	if strings.HasPrefix(trimmed, "db.") {
		return parseDbShellCommand(trimmed, defaultDB)
	}

	return nil, queryError("不支持的 MongoDB 命令。示例：show dbs、show collections、db.users.find({\"status\":\"active\"})、db.users.aggregate([...]) 或 {\"ping\": 1}")
}

type structuredPayload struct {
	DB         string          `json:"db"`
	Collection string          `json:"collection"`
	Filter     json.RawMessage `json:"filter"`
	IDFilter   json.RawMessage `json:"idFilter"`
	Sort       json.RawMessage `json:"sort"`
	Projection json.RawMessage `json:"projection"`
	Document   json.RawMessage `json:"document"`
	Keys       json.RawMessage `json:"keys"`
	Pipeline   json.RawMessage `json:"pipeline"`
	Skip       int64           `json:"skip"`
	Limit      int64           `json:"limit"`
	Many       bool            `json:"many"`
	Name       string          `json:"name"`
	Unique     bool            `json:"unique"`
}

func parseStructuredCommand(trimmed string, defaultDB string) (*ParsedCommand, error) {
	verb := trimmed
	rest := ""
	if idx := strings.IndexAny(trimmed, " \t\n\r"); idx >= 0 {
		verb = strings.ToUpper(trimmed[:idx])
		rest = strings.TrimSpace(trimmed[idx+1:])
	} else {
		verb = strings.ToUpper(trimmed)
	}

	if verb == "@SERVER_INFO" {
		return &ParsedCommand{Verb: "@SERVER_INFO", DB: defaultDB, IsMutation: false}, nil
	}

	var p structuredPayload
	if rest != "" {
		if err := json.Unmarshal([]byte(rest), &p); err != nil {
			return nil, queryError(fmt.Sprintf("%s 参数 JSON 无效: %v", verb, err))
		}
	}
	db := strings.TrimSpace(p.DB)
	if db == "" {
		db = defaultDB
	}

	switch verb {
	case "@FIND":
		if p.Collection == "" {
			return nil, queryError("@FIND 缺少 collection")
		}
		filter, err := parseBsonDoc(p.Filter)
		if err != nil {
			return nil, queryError("筛选条件 " + err.Error())
		}
		sortDoc, err := parseBsonDoc(p.Sort)
		if err != nil {
			return nil, queryError("排序条件 " + err.Error())
		}
		projDoc, err := parseBsonDoc(p.Projection)
		if err != nil {
			return nil, queryError("投影条件 " + err.Error())
		}
		return &ParsedCommand{
			Verb:       "@FIND",
			DB:         db,
			Collection: p.Collection,
			Filter:     filter,
			Sort:       sortDoc,
			Projection: projDoc,
			Skip:       max(p.Skip, 0),
			Limit:      p.Limit,
			IsMutation: false,
		}, nil

	case "@COUNT":
		if p.Collection == "" {
			return nil, queryError("@COUNT 缺少 collection")
		}
		filter, err := parseBsonDoc(p.Filter)
		if err != nil {
			return nil, queryError("筛选条件 " + err.Error())
		}
		return &ParsedCommand{
			Verb:       "@COUNT",
			DB:         db,
			Collection: p.Collection,
			Filter:     filter,
			IsMutation: false,
		}, nil

	case "@INSERT":
		if p.Collection == "" {
			return nil, queryError("@INSERT 缺少 collection")
		}
		doc, err := parseBsonDoc(p.Document)
		if err != nil {
			return nil, queryError("文档 " + err.Error())
		}
		return &ParsedCommand{
			Verb:       "@INSERT",
			DB:         db,
			Collection: p.Collection,
			Document:   doc,
			IsMutation: true,
		}, nil

	case "@REPLACE":
		if p.Collection == "" {
			return nil, queryError("@REPLACE 缺少 collection")
		}
		idFilter, err := parseBsonDoc(p.IDFilter)
		if err != nil || len(idFilter) == 0 {
			return nil, queryError("@REPLACE 缺少有效的 idFilter")
		}
		doc, err := parseBsonDoc(p.Document)
		if err != nil {
			return nil, queryError("文档 " + err.Error())
		}
		return &ParsedCommand{
			Verb:       "@REPLACE",
			DB:         db,
			Collection: p.Collection,
			Filter:     idFilter,
			Document:   doc,
			IsMutation: true,
		}, nil

	case "@DELETE":
		if p.Collection == "" {
			return nil, queryError("@DELETE 缺少 collection")
		}
		rawFilter := p.IDFilter
		if len(rawFilter) == 0 {
			rawFilter = p.Filter
		}
		filter, err := parseBsonDoc(rawFilter)
		if err != nil {
			return nil, queryError("删除条件 " + err.Error())
		}
		if !p.Many && len(filter) == 0 {
			return nil, queryError("@DELETE 单条删除必须指定 idFilter")
		}
		return &ParsedCommand{
			Verb:       "@DELETE",
			DB:         db,
			Collection: p.Collection,
			Filter:     filter,
			Many:       p.Many,
			IsMutation: true,
		}, nil

	case "@AGGREGATE":
		if p.Collection == "" {
			return nil, queryError("@AGGREGATE 缺少 collection")
		}
		pipeline, mutates, err := parseBsonPipeline(p.Pipeline)
		if err != nil {
			return nil, queryError(err.Error())
		}
		return &ParsedCommand{
			Verb:       "@AGGREGATE",
			DB:         db,
			Collection: p.Collection,
			Pipeline:   pipeline,
			Limit:      p.Limit,
			IsMutation: mutates,
		}, nil

	case "@INDEXES":
		if p.Collection == "" {
			return nil, queryError("@INDEXES 缺少 collection")
		}
		return &ParsedCommand{
			Verb:       "@INDEXES",
			DB:         db,
			Collection: p.Collection,
			IsMutation: false,
		}, nil

	case "@CREATE_INDEX":
		if p.Collection == "" {
			return nil, queryError("@CREATE_INDEX 缺少 collection")
		}
		keys, err := parseBsonDoc(p.Keys)
		if err != nil || len(keys) == 0 {
			return nil, queryError("@CREATE_INDEX 缺少有效的索引字段 keys")
		}
		return &ParsedCommand{
			Verb:       "@CREATE_INDEX",
			DB:         db,
			Collection: p.Collection,
			Document:   keys,
			IndexName:  strings.TrimSpace(p.Name),
			Unique:     p.Unique,
			IsMutation: true,
		}, nil

	case "@DROP_INDEX":
		if p.Collection == "" || strings.TrimSpace(p.Name) == "" {
			return nil, queryError("@DROP_INDEX 缺少 collection 或 name")
		}
		return &ParsedCommand{
			Verb:       "@DROP_INDEX",
			DB:         db,
			Collection: p.Collection,
			IndexName:  strings.TrimSpace(p.Name),
			IsMutation: true,
		}, nil

	case "@DROP_COLLECTION":
		if p.Collection == "" {
			return nil, queryError("@DROP_COLLECTION 缺少 collection")
		}
		return &ParsedCommand{
			Verb:       "@DROP_COLLECTION",
			DB:         db,
			Collection: p.Collection,
			IsMutation: true,
		}, nil

	default:
		return nil, queryError(fmt.Sprintf("未知的内部命令 %s", verb))
	}
}

// parseDbShellCommand supports interactive commands like:
//   db.users.find({"status": "active"})
//   db.users.findOne({"_id": 1})
//   db.users.countDocuments({"active": true})
//   db.users.aggregate([{"$match": {"active": true}}, {"$limit": 10}])
//   db.users.getIndexes()
//   db.users.insertOne({"name": "Alice"})
//   db.users.updateOne({"_id": 1}, {"$set": {"name": "Bob"}})
//   db.users.deleteOne({"_id": 1})
//   db.users.deleteMany({"status": "expired"})
//   db.getCollection("my.dotted.coll").find({})
func parseDbShellCommand(src string, defaultDB string) (*ParsedCommand, error) {
	rest := strings.TrimPrefix(src, "db.")
	var coll string
	var afterColl string

	if strings.HasPrefix(rest, "getCollection(") {
		closeIdx := strings.IndexByte(rest, ')')
		if closeIdx < 0 || closeIdx+2 > len(rest) || rest[closeIdx+1] != '.' {
			return nil, queryError("db.getCollection(...) 语法无效")
		}
		rawName := strings.TrimSpace(rest[len("getCollection("):closeIdx])
		coll = strings.Trim(rawName, `"'`)
		afterColl = rest[closeIdx+2:]
	} else {
		// Split at the last `.` before the first `(`.
		parenIdx := strings.IndexByte(rest, '(')
		if parenIdx < 0 {
			return nil, queryError("命令缺少方法调用，例如 db.users.find({})")
		}
		dotIdx := strings.LastIndexByte(rest[:parenIdx], '.')
		if dotIdx <= 0 {
			return nil, queryError("命令缺少集合名或方法名，例如 db.users.find({})")
		}
		coll = strings.TrimSpace(rest[:dotIdx])
		afterColl = rest[dotIdx+1:]
	}
	if coll == "" {
		return nil, queryError("集合名不能为空")
	}

	parenStart := strings.IndexByte(afterColl, '(')
	if parenStart <= 0 || !strings.HasSuffix(afterColl, ")") {
		return nil, queryError("方法调用必须以 (...) 结尾")
	}
	method := strings.TrimSpace(afterColl[:parenStart])
	argsStr := strings.TrimSpace(afterColl[parenStart+1 : len(afterColl)-1])
	args, err := splitTopLevelArgs(argsStr)
	if err != nil {
		return nil, queryError(err.Error())
	}

	switch method {
	case "find":
		filter := bson.D{}
		proj := bson.D{}
		if len(args) >= 1 && args[0] != "" {
			filter, err = parseBsonDocString(args[0])
			if err != nil {
				return nil, queryError("find 筛选条件 " + err.Error())
			}
		}
		if len(args) >= 2 && args[1] != "" {
			proj, err = parseBsonDocString(args[1])
			if err != nil {
				return nil, queryError("find 投影 " + err.Error())
			}
		}
		return &ParsedCommand{Verb: "@FIND", DB: defaultDB, Collection: coll, Filter: filter, Projection: proj, IsMutation: false}, nil

	case "findOne":
		filter := bson.D{}
		if len(args) >= 1 && args[0] != "" {
			filter, err = parseBsonDocString(args[0])
			if err != nil {
				return nil, queryError("findOne 筛选条件 " + err.Error())
			}
		}
		return &ParsedCommand{Verb: "@FIND", DB: defaultDB, Collection: coll, Filter: filter, Limit: 1, IsMutation: false}, nil

	case "countDocuments", "count":
		filter := bson.D{}
		if len(args) >= 1 && args[0] != "" {
			filter, err = parseBsonDocString(args[0])
			if err != nil {
				return nil, queryError("countDocuments 筛选条件 " + err.Error())
			}
		}
		return &ParsedCommand{Verb: "@COUNT", DB: defaultDB, Collection: coll, Filter: filter, IsMutation: false}, nil

	case "aggregate":
		if len(args) < 1 || args[0] == "" {
			return nil, queryError("aggregate 缺少管道数组参数")
		}
		pipeline, mutates, err := parseBsonPipeline(json.RawMessage(args[0]))
		if err != nil {
			return nil, queryError(err.Error())
		}
		return &ParsedCommand{Verb: "@AGGREGATE", DB: defaultDB, Collection: coll, Pipeline: pipeline, IsMutation: mutates}, nil

	case "getIndexes":
		return &ParsedCommand{Verb: "@INDEXES", DB: defaultDB, Collection: coll, IsMutation: false}, nil

	case "insertOne":
		if len(args) < 1 || args[0] == "" {
			return nil, queryError("insertOne 缺少文档参数")
		}
		doc, err := parseBsonDocString(args[0])
		if err != nil {
			return nil, queryError("insertOne 文档 " + err.Error())
		}
		return &ParsedCommand{Verb: "@INSERT", DB: defaultDB, Collection: coll, Document: doc, IsMutation: true}, nil

	case "updateOne", "updateMany":
		if len(args) < 2 {
			return nil, queryError(method + " 需要筛选条件与更新文档两个 JSON 参数")
		}
		filter, err := parseBsonDocString(args[0])
		if err != nil {
			return nil, queryError(method + " 筛选条件 " + err.Error())
		}
		update, err := parseBsonDocString(args[1])
		if err != nil {
			return nil, queryError(method + " 更新文档 " + err.Error())
		}
		return &ParsedCommand{
			Verb:       "UPDATE",
			DB:         defaultDB,
			Collection: coll,
			Filter:     filter,
			Update:     update,
			Many:       method == "updateMany",
			IsMutation: true,
		}, nil

	case "deleteOne", "deleteMany":
		if len(args) < 1 || args[0] == "" {
			return nil, queryError(method + " 缺少删除条件参数")
		}
		filter, err := parseBsonDocString(args[0])
		if err != nil {
			return nil, queryError(method + " 条件 " + err.Error())
		}
		return &ParsedCommand{
			Verb:       "@DELETE",
			DB:         defaultDB,
			Collection: coll,
			Filter:     filter,
			Many:       method == "deleteMany",
			IsMutation: true,
		}, nil

	default:
		return nil, queryError(fmt.Sprintf("不支持的集合方法 %s（支持 find / findOne / countDocuments / aggregate / getIndexes / insertOne / updateOne / updateMany / deleteOne / deleteMany）", method))
	}
}

func splitTopLevelArgs(src string) ([]string, error) {
	if strings.TrimSpace(src) == "" {
		return nil, nil
	}
	var out []string
	depth := 0
	inStr := false
	escaped := false
	start := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		if inStr {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{', '[', '(':
			depth++
		case '}', ']', ')':
			depth--
			if depth < 0 {
				return nil, fmt.Errorf("括号不匹配")
			}
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(src[start:i]))
				start = i + 1
			}
		}
	}
	if inStr || depth != 0 {
		return nil, fmt.Errorf("JSON 字符串或括号未闭合")
	}
	out = append(out, strings.TrimSpace(src[start:]))
	return out, nil
}

// formatDocRelaxed renders a BSON document as readable Relaxed Extended JSON.
func formatDocRelaxed(doc bson.D) (string, error) {
	b, err := bson.MarshalExtJSON(doc, false, false)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// canonicalIdFilterJSON encodes `{"_id": id}` in Canonical Extended JSON so
// subsequent `@REPLACE` / `@DELETE` operations match exact BSON types (ObjectId, Int32 vs Int64, UUID, etc.).
func canonicalIdFilterJSON(doc bson.D) (string, string) {
	for _, elem := range doc {
		if elem.Key == "_id" {
			filterDoc := bson.D{{Key: "_id", Value: elem.Value}}
			canon, err := bson.MarshalExtJSON(filterDoc, true, false)
			if err != nil {
				return humanValuePreview(elem.Value), ""
			}
			return humanValuePreview(elem.Value), string(canon)
		}
	}
	return "", ""
}

func humanValuePreview(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bson.ObjectID:
		return x.Hex()
	case string:
		return x
	case int32, int64, int, float64, bool:
		return fmt.Sprintf("%v", x)
	case bson.DateTime:
		return x.Time().UTC().Format(time.RFC3339)
	case bson.Decimal128:
		return x.String()
	default:
		if raw, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: v}}, false, false); err == nil {
			var obj map[string]json.RawMessage
			if json.Unmarshal(raw, &obj) == nil {
				if val, ok := obj["v"]; ok {
					return string(val)
				}
			}
		}
		return fmt.Sprintf("%v", v)
	}
}

func bsonTypeName(v any) string {
	switch v.(type) {
	case nil:
		return "Null"
	case bson.ObjectID:
		return "ObjectId"
	case string:
		return "String"
	case bool:
		return "Boolean"
	case int32:
		return "Int32"
	case int64:
		return "Int64"
	case float64:
		return "Double"
	case bson.Decimal128:
		return "Decimal128"
	case bson.DateTime:
		return "Date"
	case bson.Timestamp:
		return "Timestamp"
	case bson.Binary:
		return "Binary"
	case bson.Regex:
		return "Regex"
	case bson.D, bson.M:
		return "Object"
	case bson.A:
		return "Array"
	default:
		return "BSON"
	}
}

// inferColumnsFromDocs builds a ColumnInfo summary from sampled documents.
// `_id` is always listed first as the primary key.
func inferColumnsFromDocs(docs []bson.D) []ColumnInfo {
	type fieldStats struct {
		types    map[string]struct{}
		seen     int
		seenNull bool
	}
	stats := map[string]*fieldStats{}
	total := len(docs)
	for _, doc := range docs {
		for _, elem := range doc {
			st := stats[elem.Key]
			if st == nil {
				st = &fieldStats{types: map[string]struct{}{}}
				stats[elem.Key] = st
			}
			st.seen++
			if elem.Value == nil {
				st.seenNull = true
			} else {
				st.types[bsonTypeName(elem.Value)] = struct{}{}
			}
		}
	}

	keys := make([]string, 0, len(stats)+1)
	if _, hasID := stats["_id"]; !hasID {
		stats["_id"] = &fieldStats{types: map[string]struct{}{"ObjectId": {}}, seen: total}
	}
	for k := range stats {
		if k != "_id" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	keys = append([]string{"_id"}, keys...)

	cols := make([]ColumnInfo, 0, len(keys))
	for _, k := range keys {
		st := stats[k]
		typeNames := make([]string, 0, len(st.types))
		for t := range st.types {
			typeNames = append(typeNames, t)
		}
		sort.Strings(typeNames)
		dataType := "Null"
		if len(typeNames) > 0 {
			dataType = strings.Join(typeNames, " | ")
		}
		nullable := k != "_id" && (st.seenNull || st.seen < total)
		cols = append(cols, ColumnInfo{
			Name:       k,
			DataType:   dataType,
			Nullable:   nullable,
			PrimaryKey: k == "_id",
		})
	}
	return cols
}
