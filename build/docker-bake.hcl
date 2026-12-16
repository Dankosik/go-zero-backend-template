variable "COMMANDS" {}
variable "CONTEXTS" {}
variable "PLATFORM" {}
variable "REPOSITORY" {}
variable "SOURCE" {}
variable "REVISION" {}
variable "SOURCE_DATE_EPOCH" {}
variable "LAYOUT" { default = "" }

target "images" {
  matrix = { id = split(",", COMMANDS) }
  name = replace(id, "/", "_")
  context = "${CONTEXTS}/${id}"
  platforms = [PLATFORM]
  tags = ["${REPOSITORY}/${id}:${LAYOUT == "" ? "local" : "candidate"}"]
  args = {
    SERVICE = split("/", id)[0]
    COMMAND = split("/", id)[1]
    SOURCE = SOURCE
    REVISION = REVISION
    SOURCE_DATE_EPOCH = SOURCE_DATE_EPOCH
  }
  output = LAYOUT == "" ? [{ type = "docker" }] : [{
    type = "oci"
    tar = "false"
    dest = "${LAYOUT}/${id}/oci"
    rewrite-timestamp = "true"
    compression = "gzip"
  }]
}
