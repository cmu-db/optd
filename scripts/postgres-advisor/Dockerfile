# PostgreSQL 17.9; official multi-platform image digest, not a floating latest tag.
FROM postgres@sha256:6f30057d31f5861b66f3545d4821f987aacf1dd920765f0acadea0c58ff975b1
LABEL org.optd.fixture="postgres17-pg_hint_plan1.7.0" \
      org.optd.hint-source-sha256="06dd306328c67a4248f48403c50444f30959fb61ebe963248dbc2afb396fe600"
# local.sh checks the pinned official release archive before building.
COPY pg_hint_plan.tar.gz /tmp/pg_hint_plan.tar.gz
RUN apk add --no-cache --virtual .hint-build build-base flex bison \
    && mkdir /tmp/pg_hint_plan \
    && tar -xzf /tmp/pg_hint_plan.tar.gz -C /tmp/pg_hint_plan --strip-components=1 \
    && make -C /tmp/pg_hint_plan with_llvm=no \
    && make -C /tmp/pg_hint_plan with_llvm=no install \
    && rm -rf /tmp/pg_hint_plan /tmp/pg_hint_plan.tar.gz \
    && apk del .hint-build
CMD ["postgres", "-c", "shared_preload_libraries=pg_hint_plan"]
