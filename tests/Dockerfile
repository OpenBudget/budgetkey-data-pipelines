# Build this from the root of the repo: docker build -f tests/Dockerfile .
FROM budgetkey/budgetkey-data-pipelines:latest

USER root
# Test the code of this checkout, not the code that's already in the image
# (which is of the last deployed version).
COPY . /testenv
WORKDIR /testenv
ENV PYTHONPATH=/testenv
# The tests run in the image's own Python environment, the same one as in production.
# A separate environment (tox, virtualenv) would need to install celery 4 again,
# and pip 24.1 and later refuses to do that.
RUN make install
ENTRYPOINT ["make", "test"]
