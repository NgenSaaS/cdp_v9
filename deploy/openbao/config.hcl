# OpenBao for the platform's secret store (E35-1, E36-3). NOT YET RUN by the project's CI: the
# settings below follow the OpenBao documentation; check them on your first start.
#
# Data lives in OpenBao's own integrated storage (Raft) on the volume `openbao-data`, so there is no
# database to prepare. (OpenBao can also keep its data in PostgreSQL; that is not set up here.)
# The unseal key is a file of 32 bytes (raw, hex or base64), so the server starts by itself after a
# restart. Key ids must not change while a key is in use. See docs/operations/SECRETS.md for rotating
# the key and for unsealing with a cloud key service instead.
ui            = false
disable_mlock = true

listener "tcp" {
  address     = "0.0.0.0:8200"
  tls_disable = true # inside the compose network only; put TLS in front for anything else
}

storage "raft" {
  path    = "/openbao/data"
  node_id = "cdp-1"
}

seal "static" {
  current_key_id = "1"
  current_key    = "file:///run/secrets/openbao_unseal_key"
}

# To unseal with a cloud key service instead of a key file, replace the stanza above with one of
# these (settings per the OpenBao documentation; NOT run by this project). Credentials come from the
# environment or the host's role, never from this file. Moving an existing install from the static
# seal to one of these is a seal migration: follow the OpenBao documentation before changing it.
#
# seal "awskms" {
#   region     = "eu-west-1"
#   kms_key_id = "<the KMS key id or alias>"
# }
#
# seal "gcpckms" {
#   project    = "<project>"
#   region     = "global"
#   key_ring   = "<key ring>"
#   crypto_key = "<key>"
# }

api_addr     = "http://openbao:8200"
cluster_addr = "http://openbao:8201"

# Audit devices are declared here; creating one over the API is off by default (CVE-2025-54997).
audit "file" "to_file" {
  options {
    file_path = "/openbao/logs/audit.log"
  }
}
