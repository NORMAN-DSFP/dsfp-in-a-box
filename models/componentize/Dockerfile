# componentize - second step of the sample processing pipeline (see runtime.R).
#
# One-off batch container, invoked the same way as models/parse (see comment
# there). Memory-hungry: pattern.search is O(n^2), so run with at least 4GB
# available to the container.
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

COPY runtime.R /app/runtime.R

RUN R -e "install.packages(c('readr', 'aws.s3', 'enviPat', 'BiocManager', 'remotes'), repos='https://cloud.r-project.org')"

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

