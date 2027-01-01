# Build this from the root of the repo: docker build -f tests/Dockerfile .
FROM budgetkey/budgetkey-data-pipelines:latest

USER root
# The image has only the package and not the tests, so copy the whole checkout.
# Test its code and not the one that's in the image, which may be of an older version when this is built by hand.
COPY . /testenv
WORKDIR /testenv
ENV PYTHONPATH=/testenv
# The tests run in the image's own Python environment, the same one as in production.
# A separate environment (tox, virtualenv) would need to install celery 4 again,
# and pip 24.1 and later refuses to do that.
RUN make install
ENTRYPOINT ["make", "test"]
