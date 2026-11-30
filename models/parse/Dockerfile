# parse - first step of the sample processing pipeline (see runtime.R).
#
# This image is not a long-running service: the dashboard backend invokes it
# as a one-off container via `docker run <image> Rscript runtime.R <collection_id> <sample_id>`
# (dockerode's `docker.run`), the same pattern already used for data-loader
# and init-elasticsearch in this repo. AWS credentials are supplied at
# container run time through environment variables — never baked into the
# image.
FROM r-base:4.3.1

USER root

RUN apt-get update && apt-get install -y \
    curl \
    libcurl4-openssl-dev \
    libssl-dev \
    libxml2-dev \
    libgit2-dev \
    libsodium-dev \
    libfontconfig1-dev \
    libharfbuzz-dev \
    libfribidi-dev \
    libfreetype6-dev \
    libpng-dev \
    libtiff5-dev \
    libjpeg-dev \
    libicu-dev \
    libuv1-dev \
    libnetcdf-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY parse/runtime.R /app/runtime.R

# Core CRAN dependencies.
RUN R -e "install.packages(c('readr', 'aws.s3', 'enviPat', 'BiocManager', 'remotes', 'caTools', 'XML'), repos='https://cloud.r-project.org')"

# xcms depends on ncdf4, mzR, and MSnbase. Install the Bioconductor chain
# explicitly so the missing piece is obvious if one of them regresses.
RUN R -e "BiocManager::install(c('ncdf4', 'mzR', 'MSnbase', 'xcms'), update = FALSE, ask = FALSE)"

# 'nontargetData' is a required (hard) dependency of nontarget and is not on
# CRAN. mgcv (also a hard dependency) already ships bundled with base R.
RUN R -e "remotes::install_github('blosloos/nontargetData')"

# The upstream repository is unavailable; use the archived CRAN release.
RUN set -eux; \
    curl -fL -o /tmp/nontarget.tar.gz https://cran.r-project.org/src/contrib/Archive/nontarget/nontarget_1.9.tar.gz; \
    R CMD INSTALL /tmp/nontarget.tar.gz

# 'peakTrAMS' is a private/unpublished package with no public install URL.
# Place its source tarball (the standard R source-package format produced by
# `R CMD build peakTrAMS/`) in this folder before building, named
# peakTrAMS_<version>.tar.gz — the wildcard COPY below picks it up.
COPY peakTrAMS_*.tar.gz /tmp/
RUN R -e "install.packages(list.files('/tmp', pattern='^peakTrAMS_.*\\\\.tar\\\\.gz$', full.names = TRUE), repos = NULL, type = 'source')"

# No CMD/default args: the dashboard backend always supplies
# ["Rscript", "runtime.R", "<collection_id>", "<sample_id>"] as the run
# command, so an ENTRYPOINT would only get in the way.
