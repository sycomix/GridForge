param(
    [string]$action = "build"
)

function Test-Protoc {
    try {
        protoc --version > $null 2>&1
        return $true
    } catch {
        Write-Output "protoc not found. Install protoc and ensure it's on PATH. See https://github.com/protocolbuffers/protobuf/releases"
        return $false
    }
}

switch ($action) {
    "build" {
        if (-not (Test-Protoc)) { Write-Output "Aborting build: protoc not found"; exit 1 }
        cargo build --workspace
    }
    "start-controller" {
        cargo run -p grid-controller
    }
    "start-node" {
        cargo run -p grid-node
    }
    default {
        Write-Output "Unknown action: $action"
    }
}
