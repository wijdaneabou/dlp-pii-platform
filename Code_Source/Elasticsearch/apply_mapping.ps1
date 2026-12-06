$ES = "http://localhost:9200"
$dir = Split-Path -Parent $MyInvocation.MyCommand.Path
curl.exe -s -X DELETE "$ES/dlp-logs-bronze" | Out-Null
curl.exe -s -X DELETE "$ES/dlp-logs-rejected" | Out-Null
curl.exe -s -X PUT "$ES/dlp-logs-bronze" -H "Content-Type: application/json" --data-binary "@$dir\dlp-logs-bronze.json"; ""
$rej = '{"settings":{"number_of_shards":1,"number_of_replicas":1},"mappings":{"dynamic":false,"properties":{"@timestamp":{"type":"date"},"tags":{"type":"keyword"},"log_id":{"type":"keyword"},"app_name":{"type":"keyword"},"error_class":{"type":"keyword"},"ingest_run_id":{"type":"keyword"},"ingested_at":{"type":"date"},"event":{"properties":{"original":{"type":"text"}}}}}}'
$rej | curl.exe -s -X PUT "$ES/dlp-logs-rejected" -H "Content-Type: application/json" --data-binary "@-"; ""