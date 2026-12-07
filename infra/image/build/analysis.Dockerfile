FROM open-binder-design-esmfold2:pinned
USER root
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    build-essential git dssp mmseqs2 poppler-utils && rm -rf /var/lib/apt/lists/*
RUN python -m pip install --no-cache-dir DockQ==2.1.3 gemmi==0.7.5
RUN git clone https://github.com/pylelab/USalign.git /opt/USalign && \
    git -C /opt/USalign checkout d0d68be6c6fb2fd439f7b8b69a6ab929bb478355 && \
    cd /opt/USalign && make USalign TMalign && \
    cp USalign /usr/local/bin/USalign && cp TMalign /usr/local/bin/TMalign && \
    ln -s /usr/local/bin/TMalign /usr/local/bin/TM-align && ln -s /usr/local/bin/USalign /usr/local/bin/US-align
COPY evaluation /opt/evaluation
ENV PYTHONPATH=/opt
WORKDIR /workspace
