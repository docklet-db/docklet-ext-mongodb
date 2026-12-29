package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func strPtr(s string) *string { return &s }

func TestManifestMatchesDriverAndAPIVersion(t *testing.T) {
	raw, err := os.ReadFile("manifest.json")
	if err != nil {
		t.Fatalf("read manifest.json: %v", err)
	}
	var m struct {
		ID         string `json:"id"`
		Kind       string `json:"kind"`
		Version    string `json:"version"`
		APIVersion string `json:"apiVersion"`
		Executable string `json:"executable"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("parse manifest.json: %v", err)
	}
	if m.ID != "mongodb" || m.Kind != "mongodb" {
		t.Fatalf("unexpected id/kind: %+v", m)
	}
	if m.Version != DriverVersion {
		t.Fatalf("manifest version %q != DriverVersion %q", m.Version, DriverVersion)
	}
	if m.APIVersion != APIVersion {
		t.Fatalf("manifest apiVersion %q != APIVersion %q", m.APIVersion, APIVersion)
	}
	if m.Executable != "docklet-driver-mongodb" {
		t.Fatalf("unexpected executable %q", m.Executable)
	}
}

func TestProtocolHelloCheckAndUnknownConnection(t *testing.T) {
	in := strings.NewReader(strings.Join([]string{
		`{"id":1,"op":"hello"}`,
		`{"id":2,"op":"check"}`,
		`{"id":3,"op":"listSchemas","connection":"missing-conn"}`,
	}, "\n") + "\n")
	var out bytes.Buffer
	if err := Serve(NewMongoDriver(), DriverVersion, in, &out); err != nil {
		t.Fatalf("Serve returned error: %v", err)
	}

	replies := map[uint64]map[string]any{}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("invalid reply JSON %q: %v", line, err)
		}
		replies[uint64(m["id"].(float64))] = m
	}

	hello := replies[1]["ok"].(map[string]any)
	if hello["kind"] != "mongodb" || hello["apiVersion"] != APIVersion || hello["driverVersion"] != DriverVersion {
		t.Fatalf("unexpected hello: %+v", hello)
	}
	if _, ok := replies[2]["ok"].(string); !ok {
		t.Fatalf("expected string check ok, got %+v", replies[2])
	}
	errObj := replies[3]["error"].(map[string]any)
	if errObj["code"] != "unknownConnection" || errObj["connection"] != "missing-conn" {
		t.Fatalf("unexpected error reply: %+v", errObj)
	}
}

func TestBuildClientOptionsStandardSRVAndTunnelDirect(t *testing.T) {
	opts, db, err := buildClientOptions(ConnectionConfig{
		Kind:             "mongodb",
		Host:             "127.0.0.1",
		Port:             27017,
		Database:         strPtr("app"),
		AuthSource:       strPtr("admin"),
		User:             strPtr("dev"),
		SSLMode:          "require",
		DirectConnection: true,
	}, strPtr("s3cr3t"))
	if err != nil {
		t.Fatalf("standard config failed: %v", err)
	}
	if db != "app" {
		t.Fatalf("expected default db app, got %q", db)
	}
	if opts.Direct == nil || !*opts.Direct {
		t.Fatalf("expected DirectConnection=true")
	}
	if opts.Auth == nil || opts.Auth.Username != "dev" || opts.Auth.AuthSource != "admin" {
		t.Fatalf("unexpected auth config: %+v", opts.Auth)
	}
	if opts.TLSConfig == nil {
		t.Fatalf("expected TLSConfig for sslMode=require")
	}

	// SRV defaults TLS on and never sets DirectConnection.
	srvOpts, srvDB, err := buildClientOptions(ConnectionConfig{
		Kind:     "mongodb",
		Host:     "cluster0.example.net",
		Database: strPtr("prod"),
		SRV:      true,
	}, nil)
	if err != nil {
		t.Fatalf("SRV config failed: %v", err)
	}
	if srvDB != "prod" {
		t.Fatalf("expected prod, got %q", srvDB)
	}
	if srvOpts.TLSConfig == nil {
		t.Fatalf("expected TLS enabled by default for SRV")
	}
	if srvOpts.Direct != nil && *srvOpts.Direct {
		t.Fatalf("SRV must not set DirectConnection")
	}

	// Empty host rejected.
	if _, _, err := buildClientOptions(ConnectionConfig{Kind: "mongodb", Host: "  "}, nil); err == nil {
		t.Fatalf("expected empty host to fail")
	}
}

func TestSanitizeErrorRedactsPassword(t *testing.T) {
	pwd := strPtr("My$ecretP@ss!")
	cleaned := sanitizeError(errors.New("dial failed with My$ecretP@ss!"), pwd)
	if strings.Contains(cleaned, *pwd) {
		t.Fatalf("password leaked in error message: %s", cleaned)
	}
	if !strings.Contains(cleaned, "***") {
		t.Fatalf("expected redacted marker: %s", cleaned)
	}
}

func TestParseMongoCommandsAndMutationGuard(t *testing.T) {
	reads := []string{
		`show dbs`,
		`show collections`,
		`use shop`,
		`@FIND {"db":"shop","collection":"orders","filter":{"status":"paid"},"sort":{"_id":-1},"skip":10,"limit":25}`,
		`@COUNT {"db":"shop","collection":"orders","filter":{"status":"paid"}}`,
		`@AGGREGATE {"db":"shop","collection":"orders","pipeline":[{"$match":{"status":"paid"}},{"$group":{"_id":"$user","total":{"$sum":"$amount"}}}]}`,
		`@INDEXES {"db":"shop","collection":"orders"}`,
		`@SERVER_INFO`,
		`db.orders.find({"status": "paid"})`,
		`db.orders.findOne({"total": {"$gt": 100}})`,
		`db.orders.countDocuments({"status": "paid"})`,
		`db.orders.aggregate([{"$match": {"status": "paid"}}])`,
		`db.orders.getIndexes()`,
		`{"ping": 1}`,
		`{"collStats": "orders"}`,
	}
	for _, src := range reads {
		cmd, err := ParseMongoCommand(src, "shop")
		if err != nil {
			t.Fatalf("expected read command to parse (%s): %v", src, err)
		}
		if cmd.IsMutation {
			t.Fatalf("expected read classification for %s", src)
		}
	}

	mutations := []string{
		`@INSERT {"db":"shop","collection":"orders","document":{"status":"new","total":42}}`,
		`@REPLACE {"db":"shop","collection":"orders","idFilter":{"_id":{"$oid":"507f1f77bcf86cd799439011"}},"document":{"status":"paid"}}`,
		`@DELETE {"db":"shop","collection":"orders","idFilter":{"_id":{"$oid":"507f1f77bcf86cd799439011"}}}`,
		`@AGGREGATE {"db":"shop","collection":"orders","pipeline":[{"$match":{}},{"$out":"archive"}]}`,
		`@AGGREGATE {"db":"shop","collection":"orders","pipeline":[{"$merge":{"into":"archive"}}]}`,
		`@CREATE_INDEX {"db":"shop","collection":"orders","keys":{"email":1},"unique":true}`,
		`@DROP_INDEX {"db":"shop","collection":"orders","name":"email_1"}`,
		`@DROP_COLLECTION {"db":"shop","collection":"orders"}`,
		`db.orders.insertOne({"name": "Alice"})`,
		`db.orders.updateOne({"_id": 1}, {"$set": {"status": "done"}})`,
		`db.orders.deleteOne({"_id": 1})`,
		`db.orders.deleteMany({"status": "expired"})`,
		`{"dropDatabase": 1}`,
	}
	for _, src := range mutations {
		cmd, err := ParseMongoCommand(src, "shop")
		if err != nil {
			t.Fatalf("expected mutation command to parse (%s): %v", src, err)
		}
		if !cmd.IsMutation {
			t.Fatalf("expected mutation classification for %s", src)
		}
	}
}

func TestCanonicalIdPreservesObjectIDAndInt64(t *testing.T) {
	oid, err := bson.ObjectIDFromHex("507f1f77bcf86cd799439011")
	if err != nil {
		t.Fatal(err)
	}
	doc := bson.D{
		{Key: "_id", Value: oid},
		{Key: "count", Value: int64(9007199254740993)},
		{Key: "name", Value: "Alice"},
	}
	preview, canon := canonicalIdFilterJSON(doc)
	if preview != "507f1f77bcf86cd799439011" {
		t.Fatalf("unexpected ObjectId preview: %q", preview)
	}
	if !strings.Contains(canon, `"$oid":"507f1f77bcf86cd799439011"`) {
		t.Fatalf("canonical _id filter lost $oid: %s", canon)
	}

	// Ensure canonical filter parses back as a genuine bson.ObjectID (not string).
	parsed, err := parseBsonDocString(canon)
	if err != nil {
		t.Fatalf("parse canonical filter: %v", err)
	}
	if got, ok := parsed[0].Value.(bson.ObjectID); !ok || got != oid {
		t.Fatalf("expected bson.ObjectID %v, got %T %v", oid, parsed[0].Value, parsed[0].Value)
	}

	// Int64 _id stays $numberLong in canonical filter.
	intDoc := bson.D{{Key: "_id", Value: int64(42)}}
	_, intCanon := canonicalIdFilterJSON(intDoc)
	if !strings.Contains(intCanon, `"$numberLong":"42"`) {
		t.Fatalf("canonical int64 _id lost $numberLong: %s", intCanon)
	}
}

func TestInferColumnsFromDocs(t *testing.T) {
	oid, _ := bson.ObjectIDFromHex("507f1f77bcf86cd799439011")
	cols := inferColumnsFromDocs([]bson.D{
		{{Key: "_id", Value: oid}, {Key: "email", Value: "a@b.com"}, {Key: "age", Value: int32(30)}},
		{{Key: "_id", Value: oid}, {Key: "email", Value: "c@d.com"}, {Key: "tags", Value: bson.A{"vip"}}},
	})
	if len(cols) != 4 || cols[0].Name != "_id" || !cols[0].PrimaryKey || cols[0].Nullable {
		t.Fatalf("unexpected _id column: %+v", cols)
	}
	byName := map[string]ColumnInfo{}
	for _, c := range cols {
		byName[c.Name] = c
	}
	if byName["email"].DataType != "String" || byName["email"].Nullable {
		t.Fatalf("email should be non-null String: %+v", byName["email"])
	}
	if byName["age"].DataType != "Int32" || !byName["age"].Nullable {
		t.Fatalf("age should be nullable Int32: %+v", byName["age"])
	}
	if byName["tags"].DataType != "Array" || !byName["tags"].Nullable {
		t.Fatalf("tags should be nullable Array: %+v", byName["tags"])
	}
}

func TestFormatMongoServerVersionAndErrorContext(t *testing.T) {
	if got := formatMongoServerVersion(bson.M{"version": "7.0.5"}); got != "MongoDB 7.0.5" {
		t.Fatalf("standard MongoDB version mismatch: %q", got)
	}
	if got := formatMongoServerVersion(bson.M{"version": "7.0.5", "modules": bson.A{"enterprise"}}); got != "MongoDB 7.0.5 (Enterprise)" {
		t.Fatalf("Enterprise version mismatch: %q", got)
	}
	if got := formatMongoServerVersion(bson.M{"version": "7.0.42", "ferretdb": bson.M{"version": "v1.24.0"}}); got != "FerretDB v1.24.0 (MongoDB 7.0.42)" {
		t.Fatalf("FerretDB version mismatch: %q", got)
	}
	if got := formatMongoServerVersion(bson.M{"version": "5.0.0", "gitVersion": "docdb-5.0"}); got != "Amazon DocumentDB (5.0.0)" {
		t.Fatalf("DocumentDB version mismatch: %q", got)
	}
	if got := formatMongoServerVersion(bson.M{"version": "4.2.0", "_t": "BuildInfoResponse"}); got != "Azure Cosmos DB (MongoDB 4.2.0)" {
		t.Fatalf("CosmosDB version mismatch: %q", got)
	}
	if got := formatMongoServerVersion(bson.M{"version": "7.0.5", "psmdbVersion": "7.0.5-3"}); got != "Percona MongoDB 7.0.5-3" {
		t.Fatalf("Percona version mismatch: %q", got)
	}

	err := mongoQueryError(
		mongo.CommandError{Code: 13, Name: "Unauthorized", Message: "not authorized on admin"},
		"Amazon DocumentDB (5.0.0)",
		"list_collections",
	)
	if err.SQLState == nil || *err.SQLState != "MONGO-13" {
		t.Fatalf("expected MONGO-13 SQLState, got %#v", err.SQLState)
	}
	if !strings.Contains(err.Message, "server: Amazon DocumentDB (5.0.0)") || !strings.Contains(err.Message, "Code 13 (Unauthorized)") || !strings.Contains(err.Message, "op: list_collections") {
		t.Fatalf("missing diagnostic context in error message: %q", err.Message)
	}
}
