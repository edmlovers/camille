# Use BYTEA for Payload Columns in PostgreSQL

Store `input`, `output`, `journal_events.payload`, and `signals.payload` as `BYTEA` rather than `JSONB`.

Camille's `Codec` is pluggable (JSON by default, Protobuf or MsgPack in the future) and `storage.Store` treats payloads as opaque `[]byte`. Choosing `JSONB` would make ad-hoc SQL inspection easier but would break binary codecs and require a disruptive schema migration later.
