#!/bin/bash
# Runs after infra/image/snapshot/mount.sh; no credentials are put on the model disk.
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH=/opt/open-binder-design/project
bash /opt/open-binder-design/project/infra/image/build/package_guard.sh
: "${UPSTREAM_COMMIT:?}"
cd /opt/open-binder-design-models
mkdir -p logs weights output
exec > >(tee -a logs/prepare.log) 2>&1
if [ ! -d upstream/.git ]; then
    git clone --filter=blob:none --sparse https://github.com/anthropics/uplifting-biomolecular-modeling.git upstream
    git -C upstream sparse-checkout set common esmfold2 protenix_v2
fi
git -C upstream fetch origin "$UPSTREAM_COMMIT"
git -C upstream checkout --detach "$UPSTREAM_COMMIT"
[ "$(git -C upstream rev-parse HEAD)" = "$UPSTREAM_COMMIT" ]
printf '%s\n' "$UPSTREAM_COMMIT" > upstream-commit.txt
# Empty archives satisfy the upstream optional COPY globs without changing its Dockerfiles.
mkdir -p upstream/_jitcache
tar -cf upstream/_jitcache/esmfold2-empty-jit.tar --files-from /dev/null
tar -cf upstream/_jitcache/protenix_v2-empty-jit.tar --files-from /dev/null
# Host download helpers must not change COPY inputs and invalidate expensive image layers.
find upstream/esmfold2/opt -type d -name __pycache__ -prune -exec rm -rf {} +
sfw apt-get update -qq
sfw apt-get install -y python3-venv
python3 -m venv download-env
sfw download-env/bin/pip install 'huggingface_hub==0.36.2' 'hf_transfer==0.1.9'
# Upstream downloader verifies all 16 files against its byte sizes and SHA-256s.
HF_HUB_ENABLE_HF_TRANSFER=1 PYTHONUNBUFFERED=1 PYTHONPATH=upstream/esmfold2/opt \
    download-env/bin/python -m esmfold2_opt.weights /opt/open-binder-design-models/weights/esmfold2 > logs/weights.log 2>&1 &
WEIGHTS_PID=$!
# Compilation follows Anthropic's supplied A100/H100 recipe; GPU compatibility is tested separately.
cd upstream
if [ "$(docker image inspect --format '{{index .Config.Labels "open-binder-design.upstream"}}' open-binder-design-esmfold2:pinned 2>/dev/null || true)" != "$UPSTREAM_COMMIT" ]; then
    DOCKERFILE=$(python3 -m infra.image.build.protect_build "$PWD" "$PWD/esmfold2/environment/Dockerfile")
    DOCKER_BUILDKIT=1 docker build --progress plain -f "$DOCKERFILE" \
        --build-arg STACK=img_esmfold2_a100 --build-arg BUILD_JOBS=8 \
        --label "open-binder-design.upstream=$UPSTREAM_COMMIT" \
        -t open-binder-design-esmfold2:pinned . > ../logs/esmfold2-build.log 2>&1
fi
wait "$WEIGHTS_PID"
cd ..
docker image inspect open-binder-design-esmfold2:pinned > logs/esmfold2-image.json
# Protenix cannot be marked prepared until the exact checkpoint is available.
if [ -n "${PROTENIX_CHECKPOINT_S3:-}" ]; then
    mkdir -p weights/protenix/checkpoint
    aws s3 cp "$PROTENIX_CHECKPOINT_S3" weights/protenix/checkpoint/protenix-v2.pt
    printf '%s\n' 'Operator-supplied exact checkpoint via private S3' > logs/protenix-source.txt
fi
if [ ! -f weights/protenix/checkpoint/protenix-v2.pt ]; then
    mkdir -p weights/protenix/checkpoint
    for SOURCE in \
        'https://protenix.tos-cn-beijing.volces.com/checkpoint/protenix-v2.pt' \
        'https://huggingface.co/buckets/zard66666/protenix-v2-weights-bucket/resolve/protenix-v2.pt?download=true'; do
        echo "Trying $SOURCE" >> logs/protenix-download.log
        if curl -fLsS --retry 2 --connect-timeout 20 --max-time 1800 -w '\nHTTP %{http_code}\n' \
            -o weights/protenix/checkpoint/download.part "$SOURCE" >> logs/protenix-download.log 2>&1; then
            [ "$(stat -c %s weights/protenix/checkpoint/download.part)" = 1859785497 ]
            echo '8f931f9774a396b67033d0e58628e1834f4a1448165e04254b40a780b0c0d599  weights/protenix/checkpoint/download.part' | sha256sum -c -
            mv weights/protenix/checkpoint/download.part weights/protenix/checkpoint/protenix-v2.pt
            printf '%s\n' "$SOURCE" > logs/protenix-source.txt
            break
        fi
        rm -f weights/protenix/checkpoint/download.part
    done
fi
if [ -f weights/protenix/checkpoint/protenix-v2.pt ]; then
    [ "$(stat -c %s weights/protenix/checkpoint/protenix-v2.pt)" = 1859785497 ]
    echo '8f931f9774a396b67033d0e58628e1834f4a1448165e04254b40a780b0c0d599  weights/protenix/checkpoint/protenix-v2.pt' | sha256sum -c -
    rm -f logs/protenix-blocked.log
    if [ "$(docker image inspect --format '{{index .Config.Labels "open-binder-design.upstream"}}' open-binder-design-protenix-v2:pinned 2>/dev/null || true)" != "$UPSTREAM_COMMIT" ]; then
        (cd upstream && DOCKERFILE=$(python3 -m infra.image.build.protect_build "$PWD" "$PWD/protenix_v2/environment/Dockerfile") && DOCKER_BUILDKIT=1 docker build --progress plain -f "$DOCKERFILE" \
            --build-arg BUILD_JOBS=8 --label "open-binder-design.upstream=$UPSTREAM_COMMIT" \
            -t open-binder-design-protenix-v2:pinned .) > logs/protenix-build.log 2>&1
    fi
    docker run --rm -v "$PWD/weights/protenix:/weights/protenix" \
        -e PROTENIX_ROOT_DIR=/weights/protenix open-binder-design-protenix-v2:pinned \
        sfw bash run.sh install --weights /weights/protenix > logs/protenix-weights.log 2>&1
else
    echo 'PROTENIX BLOCKED: checkpoint downloads unavailable; see protenix-download.log. Supply the exact pinned checkpoint via --protenix-checkpoint.' | tee logs/protenix-blocked.log
fi
if [ -f upstream/.sfw/dockerignore-original.json ]; then
    python3 -m infra.image.build.protect_build --restore-ignore upstream
fi
touch ESMFOLD2_PREPARED
printf 'ESMFOLD2_PREPARED\n'
