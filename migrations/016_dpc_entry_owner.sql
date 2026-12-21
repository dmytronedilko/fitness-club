-- Which compute instance accepted a request (Д6.4, two nodes). The queue of an instance lives in its memory, so after
-- a restart only ITS unfinished requests are lost; before this column every instance failed the requests of all
-- the others when it started, so a restart of one replica broke the queue of the other. Nullable: rows of earlier
-- versions have no owner and are failed by whoever starts first, as before.
ALTER TABLE entry_request ADD COLUMN accepted_by text;
COMMENT ON COLUMN entry_request.accepted_by IS 'INSTANCE of the compute process that holds the request in its queue; written only by the DPC part';
