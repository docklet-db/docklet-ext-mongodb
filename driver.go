package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	connectTimeout = 10 * time.Second
	opTimeout      = 30 * time.Second
	sampleLimit    = 50
)

type mongoConn struct {
	client     *mongo.Client
	defaultDB  string
	serverInfo string
	mu         sync.RWMutex
	activeDB   string
}

func (c *mongoConn) queryErr(err error, op string) *DatabaseError {
	return mongoQueryError(err, c.serverInfo, op)
}

func mongoQueryError(err error, server, op string) *DatabaseError {
	if err == nil {
		return nil
	}
	if dbErr, ok := err.(*DatabaseError); ok {
		return dbErr
	}
	var sqlState *string
	var codePart string
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && cmdErr.Code != 0 {
		s := fmt.Sprintf("MONGO-%d", cmdErr.Code)
		sqlState = &s
		if cmdErr.Name != "" {
			codePart = fmt.Sprintf("Code %d (%s)", cmdErr.Code, cmdErr.Name)
		} else {
			codePart = fmt.Sprintf("Code %d", cmdErr.Code)
		}
	}
	msg := err.Error()
	ctxParts := make([]string, 0, 3)
	if srv := strings.TrimSpace(server); srv != "" {
		ctxParts = append(ctxParts, "server: "+srv)
	}
	if codePart != "" {
		ctxParts = append(ctxParts, codePart)
	}
	if opName := strings.TrimSpace(op); opName != "" {
		ctxParts = append(ctxParts, "op: "+opName)
	}
	if len(ctxParts) > 0 && !strings.Contains(msg, "\n[server:") {
		msg += "\n[" + strings.Join(ctxParts, " | ") + "]"
	}
	return &DatabaseError{Code: "query", Message: msg, SQLState: sqlState}
}

// formatMongoServerVersion identifies MongoDB and wire-compatible derivatives (FerretDB,
// Amazon DocumentDB, Azure Cosmos DB, Percona Server for MongoDB) from a buildInfo response.
func formatMongoServerVersion(info bson.M) string {
	ver, _ := info["version"].(string)
	ver = strings.TrimSpace(ver)
	gitVer, _ := info["gitVersion"].(string)
	lcGit := strings.ToLower(gitVer)

	// 1. FerretDB exposes `ferretdb: { version: "..." }` or `ferretdbVersion`.
	if fVer, ok := info["ferretdbVersion"].(string); ok && strings.TrimSpace(fVer) != "" {
		fv := strings.TrimSpace(fVer)
		if ver != "" {
			return fmt.Sprintf("FerretDB %s (MongoDB %s)", fv, ver)
		}
		return "FerretDB " + fv
	}
	if fObj, ok := info["ferretdb"].(bson.M); ok {
		if fVer, ok := fObj["version"].(string); ok && strings.TrimSpace(fVer) != "" {
			fv := strings.TrimSpace(fVer)
			if ver != "" {
				return fmt.Sprintf("FerretDB %s (MongoDB %s)", fv, ver)
			}
			return "FerretDB " + fv
		}
	}
	if strings.Contains(lcGit, "ferretdb") {
		if ver != "" {
			return "FerretDB (MongoDB " + ver + ")"
		}
		return "FerretDB"
	}

	// 2. Amazon DocumentDB
	if strings.Contains(lcGit, "docdb") || strings.Contains(strings.ToLower(ver), "documentdb") {
		if ver != "" {
			return "Amazon DocumentDB (" + ver + ")"
		}
		return "Amazon DocumentDB"
	}

	// 3. Azure Cosmos DB for MongoDB
	if _, ok := info["_t"]; ok || strings.Contains(lcGit, "cosmos") {
		if ver != "" {
			return "Azure Cosmos DB (MongoDB " + ver + ")"
		}
		return "Azure Cosmos DB"
	}

	// 4. Percona Server for MongoDB
	if pVer, ok := info["psmdbVersion"].(string); ok && strings.TrimSpace(pVer) != "" {
		return "Percona MongoDB " + strings.TrimSpace(pVer)
	}

	if ver == "" {
		return ""
	}
	if mods, ok := info["modules"].(bson.A); ok {
		for _, m := range mods {
			if s, ok := m.(string); ok && strings.EqualFold(strings.TrimSpace(s), "enterprise") {
				return "MongoDB " + ver + " (Enterprise)"
			}
		}
	}
	return "MongoDB " + ver
}

func (c *mongoConn) currentDB() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.activeDB != "" {
		return c.activeDB
	}
	if c.defaultDB != "" {
		return c.defaultDB
	}
	return "admin"
}

func (c *mongoConn) setActiveDB(db string) {
	c.mu.Lock()
	c.activeDB = db
	c.mu.Unlock()
}

type MongoDriver struct {
	mu      sync.RWMutex
	conns   map[string]*mongoConn
	cancels map[string]context.CancelFunc
	seq     atomic.Uint64
}

func NewMongoDriver() *MongoDriver {
	return &MongoDriver{
		conns:   make(map[string]*mongoConn),
		cancels: make(map[string]context.CancelFunc),
	}
}

func (d *MongoDriver) Check() (string, error) {
	return "MongoDB pure-Go driver ready", nil
}

func buildClientOptions(cfg ConnectionConfig, password *string) (*options.ClientOptions, string, error) {
	if cfg.Kind != "" && cfg.Kind != "mongodb" {
		return nil, "", invalidConfig(fmt.Sprintf("unsupported kind %q for mongodb driver", cfg.Kind))
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		return nil, "", invalidConfig("主机地址不能为空")
	}

	var defaultDB string
	if cfg.Database != nil {
		defaultDB = strings.TrimSpace(*cfg.Database)
	}

	var uri string
	if cfg.SRV {
		// mongodb+srv does not take an explicit port.
		uri = "mongodb+srv://" + host + "/"
	} else {
		port := cfg.Port
		if port <= 0 {
			port = 27017
		}
		// Wrap bare IPv6 addresses in brackets.
		formattedHost := host
		if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") && !strings.Contains(host, ",") {
			formattedHost = "[" + host + "]"
		}
		// Support comma-separated replica set host lists if user passed them.
		if strings.Contains(host, ",") {
			uri = "mongodb://" + host + "/"
		} else {
			uri = fmt.Sprintf("mongodb://%s:%d/", formattedHost, port)
		}
	}
	if defaultDB != "" {
		uri += url.PathEscape(defaultDB)
	}

	opts := options.Client().
		ApplyURI(uri).
		SetAppName("Docklet").
		SetConnectTimeout(connectTimeout).
		SetServerSelectionTimeout(connectTimeout)

	if !cfg.SRV && cfg.DirectConnection {
		opts.SetDirect(true)
	}

	user := ""
	if cfg.User != nil {
		user = strings.TrimSpace(*cfg.User)
	}
	pwd := ""
	if password != nil {
		pwd = *password
	}
	if user != "" || pwd != "" {
		authSource := ""
		if cfg.AuthSource != nil {
			authSource = strings.TrimSpace(*cfg.AuthSource)
		}
		if authSource == "" {
			if defaultDB != "" {
				authSource = defaultDB
			} else {
				authSource = "admin"
			}
		}
		opts.SetAuth(options.Credential{
			Username:   user,
			Password:   pwd,
			AuthSource: authSource,
		})
	}

	sslMode := strings.ToLower(strings.TrimSpace(cfg.SSLMode))
	switch sslMode {
	case "require":
		opts.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12})
	case "prefer":
		if cfg.SRV {
			opts.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12})
		}
	case "disable":
		if !cfg.SRV {
			opts.SetTLSConfig(nil)
		}
	default:
		if cfg.SRV {
			opts.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12})
		}
	}

	return opts, defaultDB, nil
}

func isAuthError(err error) bool {
	if err == nil {
		return false
	}
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		if cmdErr.Code == 18 || cmdErr.Code == 13 || strings.EqualFold(cmdErr.Name, "AuthenticationFailed") {
			return true
		}
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "authentication failed") ||
		strings.Contains(lower, "auth error") ||
		strings.Contains(lower, "scram") && strings.Contains(lower, "failed") ||
		strings.Contains(lower, "sasl") && strings.Contains(lower, "failed")
}

func sanitizeError(err error, password *string) string {
	msg := err.Error()
	if password != nil && *password != "" {
		msg = strings.ReplaceAll(msg, *password, "***")
		msg = strings.ReplaceAll(msg, url.QueryEscape(*password), "***")
	}
	return msg
}

func dialMongo(cfg ConnectionConfig, password *string) (*mongo.Client, string, *string, error) {
	opts, defaultDB, err := buildClientOptions(cfg, password)
	if err != nil {
		return nil, "", nil, err
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, "", nil, invalidConfig(sanitizeError(err, password))
	}

	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()

	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(context.Background())
		if isAuthError(err) {
			return nil, "", nil, &DatabaseError{Code: "authenticationFailed"}
		}
		return nil, "", nil, &DatabaseError{Code: "connectionFailed", Message: sanitizeError(err, password)}
	}

	// Best-effort version probe via buildInfo (fallback gracefully on restricted roles).
	var versionStr *string
	var info bson.M
	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info); err == nil {
		if s := formatMongoServerVersion(info); s != "" {
			versionStr = &s
		}
	} else if defaultDB != "" {
		if err := client.Database(defaultDB).RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info); err == nil {
			if s := formatMongoServerVersion(info); s != "" {
				versionStr = &s
			}
		}
	}

	return client, defaultDB, versionStr, nil
}

func (d *MongoDriver) Connect(cfg ConnectionConfig, password *string) (ConnectionSummary, error) {
	client, defaultDB, versionStr, err := dialMongo(cfg, password)
	if err != nil {
		return ConnectionSummary{}, err
	}
	id := fmt.Sprintf("mongo-%d", d.seq.Add(1))
	serverInfo := ""
	if versionStr != nil {
		serverInfo = *versionStr
	}
	d.mu.Lock()
	d.conns[id] = &mongoConn{
		client:     client,
		defaultDB:  defaultDB,
		serverInfo: serverInfo,
		activeDB:   defaultDB,
	}
	d.mu.Unlock()
	return ConnectionSummary{ID: id, Kind: "mongodb", ServerVersion: versionStr}, nil
}

func (d *MongoDriver) TestConnection(cfg ConnectionConfig, password *string) (ConnectionSummary, error) {
	client, _, versionStr, err := dialMongo(cfg, password)
	if err != nil {
		return ConnectionSummary{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = client.Disconnect(ctx)
	return ConnectionSummary{ID: "test", Kind: "mongodb", ServerVersion: versionStr}, nil
}

func (d *MongoDriver) Disconnect(connID string) error {
	d.mu.Lock()
	c, ok := d.conns[connID]
	if ok {
		delete(d.conns, connID)
	}
	d.mu.Unlock()
	if !ok {
		return &DatabaseError{Code: "unknownConnection", Connection: connID}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.client.Disconnect(ctx)
	return nil
}

func (d *MongoDriver) getConn(connID string) (*mongoConn, error) {
	d.mu.RLock()
	c, ok := d.conns[connID]
	d.mu.RUnlock()
	if !ok {
		return nil, &DatabaseError{Code: "unknownConnection", Connection: connID}
	}
	return c, nil
}

func isSystemDB(name string) bool {
	return name == "admin" || name == "config" || name == "local"
}

func (d *MongoDriver) ListSchemas(connID string) ([]SchemaInfo, error) {
	c, err := d.getConn(connID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	names, err := c.client.ListDatabaseNames(ctx, bson.D{})
	if err != nil {
		// Unprivileged application users on Atlas / shared clusters often cannot run listDatabases;
		// fall back to their configured default database cleanly.
		if c.defaultDB != "" {
			return []SchemaInfo{{Name: c.defaultDB}}, nil
		}
		return nil, c.queryErr(err, "list_schemas")
	}

	sort.Slice(names, func(i, j int) bool {
		si, sj := isSystemDB(names[i]), isSystemDB(names[j])
		if si != sj {
			return !si
		}
		return strings.ToLower(names[i]) < strings.ToLower(names[j])
	})

	out := make([]SchemaInfo, 0, len(names))
	for _, n := range names {
		out = append(out, SchemaInfo{Name: n})
	}
	if len(out) == 0 && c.defaultDB != "" {
		out = append(out, SchemaInfo{Name: c.defaultDB})
	}
	return out, nil
}

func (d *MongoDriver) listCollectionsByType(connID, dbName string, viewsOnly bool) ([]TableInfo, error) {
	c, err := d.getConn(connID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	specs, err := c.client.Database(dbName).ListCollectionSpecifications(ctx, bson.D{})
	if err != nil {
		// Fallback to ListCollectionNames for older Mongo-compatible engines (DocumentDB / CosmosDB).
		names, nerr := c.client.Database(dbName).ListCollectionNames(ctx, bson.D{})
		if nerr != nil {
			return nil, c.queryErr(err, "list_collections")
		}
		if viewsOnly {
			return []TableInfo{}, nil
		}
		out := make([]TableInfo, 0, len(names))
		for _, name := range names {
			if strings.HasPrefix(name, "system.") {
				continue
			}
			out = append(out, TableInfo{Schema: dbName, Name: name, Kind: "table"})
		}
		sort.Slice(out, func(i, j int) bool {
			return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
		})
		return out, nil
	}

	out := make([]TableInfo, 0, len(specs))
	for _, spec := range specs {
		if strings.HasPrefix(spec.Name, "system.") {
			continue
		}
		isView := strings.EqualFold(spec.Type, "view")
		if viewsOnly != isView {
			continue
		}
		kind := "table"
		if isView {
			kind = "view"
		}
		out = append(out, TableInfo{Schema: dbName, Name: spec.Name, Kind: kind})
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})
	return out, nil
}

func (d *MongoDriver) ListTables(connID, schema string) ([]TableInfo, error) {
	return d.listCollectionsByType(connID, schema, false)
}

func (d *MongoDriver) ListViews(connID, schema string) ([]TableInfo, error) {
	return d.listCollectionsByType(connID, schema, true)
}

func (d *MongoDriver) DescribeTable(connID, schema, table string) (TableDescription, error) {
	c, err := d.getConn(connID)
	if err != nil {
		return TableDescription{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	coll := c.client.Database(schema).Collection(table)
	cur, err := coll.Find(ctx, bson.D{}, options.Find().SetLimit(sampleLimit))
	if err != nil {
		return TableDescription{}, c.queryErr(err, "describe_table")
	}
	defer cur.Close(ctx)

	var docs []bson.D
	if err := cur.All(ctx, &docs); err != nil {
		return TableDescription{}, c.queryErr(err, "describe_table")
	}

	return TableDescription{
		Table:   TableInfo{Schema: schema, Name: table, Kind: "table"},
		Columns: inferColumnsFromDocs(docs),
	}, nil
}

func (d *MongoDriver) DescribeDetails(connID, schema, table string) (TableDetails, error) {
	c, err := d.getConn(connID)
	if err != nil {
		return TableDetails{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()

	db := c.client.Database(schema)
	coll := db.Collection(table)
	details := TableDetails{
		Indexes:      []IndexInfo{},
		Constraints:  []ConstraintInfo{},
		ReferencedBy: []ReferencingKey{},
		Triggers:     []TriggerInfo{},
	}

	if specs, err := coll.Indexes().ListSpecifications(ctx); err == nil {
		for _, spec := range specs {
			details.Indexes = append(details.Indexes, convertIndexSpec(spec))
		}
	}

	if count, err := coll.EstimatedDocumentCount(ctx); err == nil {
		details.Stats.NumRows = &count
	}
	var stats bson.M
	if err := db.RunCommand(ctx, bson.D{{Key: "collStats", Value: table}}).Decode(&stats); err == nil {
		if sz, ok := toInt64(stats["size"]); ok {
			details.Stats.SizeBytes = &sz
		}
	}

	return details, nil
}

func convertIndexSpec(spec mongo.IndexSpecification) IndexInfo {
	var keys bson.D
	_ = bson.Unmarshal(spec.KeysDocument, &keys)

	cols := make([]IndexColumn, 0, len(keys))
	indexType := "btree"
	for _, elem := range keys {
		desc := false
		if n, ok := toInt64(elem.Value); ok {
			desc = n < 0
		} else if s, ok := elem.Value.(string); ok {
			indexType = s
		}
		cols = append(cols, IndexColumn{Name: elem.Key, Descending: desc})
	}
	unique := spec.Unique != nil && *spec.Unique
	if spec.Name == "_id_" {
		unique = true
	}
	if spec.ExpireAfterSeconds != nil {
		indexType = fmt.Sprintf("ttl (%ds)", *spec.ExpireAfterSeconds)
	}
	return IndexInfo{
		Name:      spec.Name,
		Columns:   cols,
		Unique:    unique,
		IndexType: indexType,
		Status:    "VALID",
	}
}

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	default:
		return 0, false
	}
}

func (d *MongoDriver) ExecuteQuery(connID string, req QueryRequest) (QueryResult, error) {
	c, err := d.getConn(connID)
	if err != nil {
		return QueryResult{}, err
	}

	cmd, err := ParseMongoCommand(req.SQL, c.currentDB())
	if err != nil {
		return QueryResult{}, err
	}
	if cmd.IsMutation && !req.AllowMutation {
		return QueryResult{}, &DatabaseError{Code: "mutationNotConfirmed"}
	}

	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	d.mu.Lock()
	d.cancels[req.QueryID] = cancel
	d.mu.Unlock()
	defer func() {
		cancel()
		d.mu.Lock()
		delete(d.cancels, req.QueryID)
		d.mu.Unlock()
	}()

	start := time.Now()
	res, execErr := d.runParsedCommand(ctx, c, req, cmd)
	if execErr != nil {
		if errors.Is(execErr, context.Canceled) {
			return QueryResult{}, &DatabaseError{Code: "cancelled", Query: req.QueryID}
		}
		if dbErr, ok := execErr.(*DatabaseError); ok {
			return QueryResult{}, dbErr
		}
		return QueryResult{}, c.queryErr(execErr, "")
	}
	res.QueryID = req.QueryID
	res.ElapsedMs = time.Since(start).Milliseconds()
	return res, nil
}

func (d *MongoDriver) runParsedCommand(ctx context.Context, c *mongoConn, req QueryRequest, cmd *ParsedCommand) (QueryResult, error) {
	switch cmd.Verb {
	case "USE":
		c.setActiveDB(cmd.DB)
		return QueryResult{
			Columns: []QueryColumn{{Name: "database", DataType: "TEXT"}},
			Rows:    [][]Value{{{Type: "text", Value: cmd.DB}}},
		}, nil

	case "SHOW_DBS":
		names, err := c.client.ListDatabaseNames(ctx, bson.D{})
		if err != nil {
			return QueryResult{}, err
		}
		sort.Strings(names)
		rows := make([][]Value, 0, len(names))
		for _, n := range names {
			rows = append(rows, []Value{{Type: "text", Value: n}})
		}
		return QueryResult{
			Columns: []QueryColumn{{Name: "database", DataType: "TEXT"}},
			Rows:    rows,
		}, nil

	case "SHOW_COLLECTIONS":
		specs, err := c.client.Database(cmd.DB).ListCollectionSpecifications(ctx, bson.D{})
		if err != nil {
			return QueryResult{}, err
		}
		sort.Slice(specs, func(i, j int) bool { return specs[i].Name < specs[j].Name })
		rows := make([][]Value, 0, len(specs))
		for _, s := range specs {
			rows = append(rows, []Value{
				{Type: "text", Value: s.Name},
				{Type: "text", Value: s.Type},
			})
		}
		return QueryResult{
			Columns: []QueryColumn{
				{Name: "collection", DataType: "TEXT"},
				{Name: "type", DataType: "TEXT"},
			},
			Rows: rows,
		}, nil

	case "@FIND":
		return d.execFind(ctx, c, req, cmd)

	case "@COUNT":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		var count int64
		var err error
		if len(cmd.Filter) == 0 {
			count, err = coll.EstimatedDocumentCount(ctx)
		} else {
			count, err = coll.CountDocuments(ctx, cmd.Filter)
		}
		if err != nil {
			return QueryResult{}, err
		}
		return QueryResult{
			Columns: []QueryColumn{{Name: "count", DataType: "INT"}},
			Rows:    [][]Value{{{Type: "int", Value: count}}},
		}, nil

	case "@INSERT":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		res, err := coll.InsertOne(ctx, cmd.Document)
		if err != nil {
			return QueryResult{}, err
		}
		affected := int64(1)
		idText := humanValuePreview(res.InsertedID)
		return QueryResult{
			Columns:      []QueryColumn{{Name: "insertedId", DataType: "TEXT"}},
			Rows:         [][]Value{{{Type: "text", Value: idText}}},
			RowsAffected: &affected,
		}, nil

	case "@REPLACE":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		res, err := coll.ReplaceOne(ctx, cmd.Filter, cmd.Document)
		if err != nil {
			return QueryResult{}, err
		}
		affected := res.ModifiedCount
		if affected == 0 && res.MatchedCount > 0 {
			affected = res.MatchedCount
		}
		return QueryResult{
			Columns:      []QueryColumn{},
			Rows:         [][]Value{},
			RowsAffected: &affected,
		}, nil

	case "UPDATE":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		var res *mongo.UpdateResult
		var err error
		if cmd.Many {
			res, err = coll.UpdateMany(ctx, cmd.Filter, cmd.Update)
		} else {
			res, err = coll.UpdateOne(ctx, cmd.Filter, cmd.Update)
		}
		if err != nil {
			return QueryResult{}, err
		}
		affected := res.ModifiedCount
		return QueryResult{
			Columns:      []QueryColumn{},
			Rows:         [][]Value{},
			RowsAffected: &affected,
		}, nil

	case "@DELETE":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		var res *mongo.DeleteResult
		var err error
		if cmd.Many {
			res, err = coll.DeleteMany(ctx, cmd.Filter)
		} else {
			res, err = coll.DeleteOne(ctx, cmd.Filter)
		}
		if err != nil {
			return QueryResult{}, err
		}
		affected := res.DeletedCount
		return QueryResult{
			Columns:      []QueryColumn{},
			Rows:         [][]Value{},
			RowsAffected: &affected,
		}, nil

	case "@AGGREGATE":
		return d.execAggregate(ctx, c, req, cmd)

	case "@INDEXES":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		specs, err := coll.Indexes().ListSpecifications(ctx)
		if err != nil {
			return QueryResult{}, err
		}
		rows := make([][]Value, 0, len(specs))
		for _, s := range specs {
			var keys bson.D
			_ = bson.Unmarshal(s.KeysDocument, &keys)
			keysJSON, _ := formatDocRelaxed(keys)
			unique := s.Unique != nil && *s.Unique
			if s.Name == "_id_" {
				unique = true
			}
			sparse := s.Sparse != nil && *s.Sparse
			ttlVal := Value{Type: "null"}
			if s.ExpireAfterSeconds != nil {
				ttlVal = Value{Type: "int", Value: int64(*s.ExpireAfterSeconds)}
			}
			rows = append(rows, []Value{
				{Type: "text", Value: s.Name},
				{Type: "text", Value: keysJSON},
				{Type: "bool", Value: unique},
				{Type: "bool", Value: sparse},
				ttlVal,
			})
		}
		return QueryResult{
			Columns: []QueryColumn{
				{Name: "name", DataType: "TEXT"},
				{Name: "keys", DataType: "JSON"},
				{Name: "unique", DataType: "BOOL"},
				{Name: "sparse", DataType: "BOOL"},
				{Name: "ttlSeconds", DataType: "INT"},
			},
			Rows: rows,
		}, nil

	case "@CREATE_INDEX":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		idxOpts := options.Index().SetUnique(cmd.Unique)
		if cmd.IndexName != "" {
			idxOpts.SetName(cmd.IndexName)
		}
		name, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    cmd.Document,
			Options: idxOpts,
		})
		if err != nil {
			return QueryResult{}, err
		}
		affected := int64(1)
		return QueryResult{
			Columns:      []QueryColumn{{Name: "name", DataType: "TEXT"}},
			Rows:         [][]Value{{{Type: "text", Value: name}}},
			RowsAffected: &affected,
		}, nil

	case "@DROP_INDEX":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		if err := coll.Indexes().DropOne(ctx, cmd.IndexName); err != nil {
			return QueryResult{}, err
		}
		affected := int64(1)
		return QueryResult{Columns: []QueryColumn{}, Rows: [][]Value{}, RowsAffected: &affected}, nil

	case "@DROP_COLLECTION":
		coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
		if err := coll.Drop(ctx); err != nil {
			return QueryResult{}, err
		}
		affected := int64(1)
		return QueryResult{Columns: []QueryColumn{}, Rows: [][]Value{}, RowsAffected: &affected}, nil

	case "@SERVER_INFO":
		return d.execServerInfo(ctx, c)

	case "RUN_COMMAND":
		var out bson.D
		if err := c.client.Database(cmd.DB).RunCommand(ctx, cmd.RawCmd).Decode(&out); err != nil {
			return QueryResult{}, err
		}
		jsonStr, err := formatDocRelaxed(out)
		if err != nil {
			return QueryResult{}, err
		}
		return QueryResult{
			Columns: []QueryColumn{{Name: "result", DataType: "JSON"}},
			Rows:    [][]Value{{{Type: "text", Value: jsonStr}}},
		}, nil

	default:
		return QueryResult{}, queryError("未实现的命令: " + cmd.Verb)
	}
}

func (d *MongoDriver) execFind(ctx context.Context, c *mongoConn, req QueryRequest, cmd *ParsedCommand) (QueryResult, error) {
	coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
	limit := cmd.Limit
	if limit <= 0 {
		if req.MaxRows > 0 {
			limit = int64(req.MaxRows)
		} else {
			limit = 50
		}
	}
	if limit > 5000 {
		limit = 5000
	}

	findOpts := options.Find().SetLimit(limit + 1)
	if cmd.Skip > 0 {
		findOpts.SetSkip(cmd.Skip)
	}
	if len(cmd.Sort) > 0 {
		findOpts.SetSort(cmd.Sort)
	}
	if len(cmd.Projection) > 0 {
		findOpts.SetProjection(cmd.Projection)
	}

	cur, err := coll.Find(ctx, cmd.Filter, findOpts)
	if err != nil {
		return QueryResult{}, err
	}
	defer cur.Close(ctx)

	var docs []bson.D
	if err := cur.All(ctx, &docs); err != nil {
		return QueryResult{}, err
	}
	truncated := int64(len(docs)) > limit
	if truncated {
		docs = docs[:limit]
	}

	return docsToQueryResult(docs, truncated)
}

func (d *MongoDriver) execAggregate(ctx context.Context, c *mongoConn, req QueryRequest, cmd *ParsedCommand) (QueryResult, error) {
	coll := c.client.Database(cmd.DB).Collection(cmd.Collection)
	pipeline := append([]bson.D(nil), cmd.Pipeline...)
	limit := cmd.Limit
	if limit <= 0 && req.MaxRows > 0 {
		limit = int64(req.MaxRows)
	}
	if limit <= 0 {
		limit = 200
	}
	if limit > 5000 {
		limit = 5000
	}
	if !pipelineHasMutatingStage(pipeline) {
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: limit + 1}})
	}

	cur, err := coll.Aggregate(ctx, pipeline)
	if err != nil {
		return QueryResult{}, err
	}
	defer cur.Close(ctx)

	var docs []bson.D
	if err := cur.All(ctx, &docs); err != nil {
		return QueryResult{}, err
	}
	truncated := !pipelineHasMutatingStage(cmd.Pipeline) && int64(len(docs)) > limit
	if truncated {
		docs = docs[:limit]
	}
	return docsToQueryResult(docs, truncated)
}

func docsToQueryResult(docs []bson.D, truncated bool) (QueryResult, error) {
	rows := make([][]Value, 0, len(docs))
	for _, doc := range docs {
		idPreview, idCanonical := canonicalIdFilterJSON(doc)
		relaxed, err := formatDocRelaxed(doc)
		if err != nil {
			return QueryResult{}, err
		}
		rows = append(rows, []Value{
			{Type: "text", Value: idPreview},
			{Type: "text", Value: idCanonical},
			{Type: "text", Value: relaxed},
			{Type: "int", Value: int64(len(doc))},
		})
	}
	return QueryResult{
		Columns: []QueryColumn{
			{Name: "_id", DataType: "TEXT"},
			{Name: "_idFilter", DataType: "JSON"},
			{Name: "document", DataType: "JSON"},
			{Name: "fields", DataType: "INT"},
		},
		Rows:      rows,
		Truncated: truncated,
	}, nil
}

func (d *MongoDriver) execServerInfo(ctx context.Context, c *mongoConn) (QueryResult, error) {
	rows := [][]Value{}
	add := func(section, key, val string) {
		rows = append(rows, []Value{
			{Type: "text", Value: section},
			{Type: "text", Value: key},
			{Type: "text", Value: val},
		})
	}

	var build bson.M
	if err := c.client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&build); err == nil {
		if v, ok := build["version"].(string); ok {
			add("server", "version", v)
		}
		if g, ok := build["gitVersion"].(string); ok && len(g) >= 8 {
			add("server", "git_version", g[:8])
		}
	}

	var status bson.M
	if err := c.client.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&status); err == nil {
		if host, ok := status["host"].(string); ok {
			add("server", "host", host)
		}
		if up, ok := toInt64(status["uptime"]); ok {
			add("server", "uptime_seconds", fmt.Sprintf("%d", up))
		}
		if conns, ok := status["connections"].(bson.M); ok {
			if cur, ok := toInt64(conns["current"]); ok {
				add("connections", "current", fmt.Sprintf("%d", cur))
			}
			if avail, ok := toInt64(conns["available"]); ok {
				add("connections", "available", fmt.Sprintf("%d", avail))
			}
		}
		if mem, ok := status["mem"].(bson.M); ok {
			if res, ok := toInt64(mem["resident"]); ok {
				add("memory", "resident_mb", fmt.Sprintf("%d MB", res))
			}
			if virt, ok := toInt64(mem["virtual"]); ok {
				add("memory", "virtual_mb", fmt.Sprintf("%d MB", virt))
			}
		}
		if op, ok := status["opcounters"].(bson.M); ok {
			for _, k := range []string{"query", "insert", "update", "delete", "command"} {
				if n, ok := toInt64(op[k]); ok {
					add("opcounters", k, fmt.Sprintf("%d", n))
				}
			}
		}
		if se, ok := status["storageEngine"].(bson.M); ok {
			if name, ok := se["name"].(string); ok {
				add("storage", "engine", name)
			}
		}
	}

	if len(rows) == 0 {
		// Restricted accounts: at least return current database stats or ping status.
		var dbStats bson.M
		if err := c.client.Database(c.currentDB()).RunCommand(ctx, bson.D{{Key: "dbStats", Value: 1}}).Decode(&dbStats); err == nil {
			b, _ := json.Marshal(dbStats)
			add("database", "dbStats", string(b))
		} else {
			add("server", "status", "connected (limited privileges for serverStatus)")
		}
	}

	return QueryResult{
		Columns: []QueryColumn{
			{Name: "section", DataType: "TEXT"},
			{Name: "key", DataType: "TEXT"},
			{Name: "value", DataType: "TEXT"},
		},
		Rows: rows,
	}, nil
}

func (d *MongoDriver) CancelQuery(_ string, queryID string) error {
	d.mu.RLock()
	cancel, ok := d.cancels[queryID]
	d.mu.RUnlock()
	if ok {
		cancel()
	}
	return nil
}

func (d *MongoDriver) ObjectDDL(_, _, _ string) (string, error) {
	return "", unsupportedOp("object_ddl")
}

func (d *MongoDriver) ListObjects(_, _ string) ([]SchemaObject, error) {
	return []SchemaObject{}, nil
}

func (d *MongoDriver) ExportDDL(_, _, _, _ string) (ExportedDdl, error) {
	return ExportedDdl{}, unsupportedOp("export_ddl")
}

func (d *MongoDriver) SetAutoCommit(_ string, _ bool) error {
	return unsupportedOp("set_auto_commit")
}

func (d *MongoDriver) Commit(_ string) error {
	return unsupportedOp("commit")
}

func (d *MongoDriver) Rollback(_ string) error {
	return unsupportedOp("rollback")
}
