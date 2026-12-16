#!/usr/bin/env python3
"""Publish a staged deployment only after checking its tag, CI identity and coordinates."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from zipfile import ZipFile

REPOSITORY = 'aliyun/maxcompute-connector-for-apache-flink'
LINES = ('1.16', '1.17', '1.18', '1.20', '2.4')
CENTRAL = 'https://repo.maven.apache.org/maven2/'
FINGERPRINT = 'ED90EBD8DF6C57084271C1250A1D7EE6B719FD89'
DEPLOYMENT_PATTERN = r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'


def expected_coordinates(tag):
    if not re.fullmatch(r'v\d+\.\d+\.\d+', tag):
        raise ValueError('Expected an immutable vMAJOR.MINOR.PATCH release tag')
    version = tag[1:]
    return {'pkg:maven/com.aliyun.odps/flink-connector-maxcompute-parent@' + version} | {
        'pkg:maven/com.aliyun.odps/flink-connector-maxcompute@' + version + '-' + line for line in LINES}


def expected_files(tag):
    files = set()
    for coordinate in expected_coordinates(tag):
        artifact, version = coordinate.rsplit('/', 1)[1].split('@')
        base = f'com/aliyun/odps/{artifact}/{version}/{artifact}-{version}'
        files.add(base + '.pom')
        if artifact == 'flink-connector-maxcompute':
            files.update(base + suffix for suffix in (
                '.jar', '-shaded.jar', '-sources.jar', '-javadoc.jar', '-tests.jar'))
    return files


def validated_deployment(log):
    ids = set(re.findall(r'Deployment (' + DEPLOYMENT_PATTERN + r') has been validated\b', log))
    if len(ids) != 1:
        raise ValueError('Expected exactly one validated Central deployment in the staging log')
    return ids.pop()


def sha256(stream):
    return hashlib.file_digest(stream, 'sha256').hexdigest()


def verify_bundle(bundle, files, verify_signature):
    signatures = {name + '.asc' for name in files}
    checksums = {name + suffix for name in files for suffix in ('.md5', '.sha1', '.sha256', '.sha512')}
    required = files | signatures
    allowed = required | checksums
    manifest = {}
    with ZipFile(bundle) as archive, tempfile.TemporaryDirectory() as directory:
        entries = archive.namelist()
        if len(entries) != len(set(entries)) or not required <= set(entries) <= allowed:
            raise ValueError('Staged bundle does not contain exactly the expected release and signatures')
        for name in sorted(files):
            artifact = Path(archive.extract(name, directory))
            signature = Path(archive.extract(name + '.asc', directory))
            verify_signature(artifact, signature)
            for path in (artifact, signature):
                with path.open('rb') as stream:
                    manifest[path.relative_to(directory).as_posix()] = sha256(stream)
    return manifest


def verify_signature(artifact, signature):
    result = subprocess.check_output(
        ['gpg', '--batch', '--status-fd=1', '--verify', str(signature), str(artifact)], text=True)
    signers = [line.split() for line in result.splitlines() if line.startswith('[GNUPG:] VALIDSIG ')]
    if len(signers) != 1 or signers[0][-1] != FINGERPRINT:
        raise ValueError('Unexpected release signer: ' + artifact.name)


def check_unpublished(files):
    for name in sorted(name for name in files if name.endswith('.pom')):
        try:
            with urllib.request.urlopen(urllib.request.Request(CENTRAL + name, method='HEAD'), timeout=30):
                raise ValueError('Coordinate already public; rerun only the failed job: ' + name)
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise


def read_manifest(path, files):
    lines = path.read_text().splitlines()
    manifest = {}
    for line in lines:
        digest, name = line.split('  ', 1)
        if not re.fullmatch(r'[0-9a-f]{64}', digest) or name in manifest:
            raise ValueError('Invalid or duplicate release checksum')
        manifest[name] = digest
    if manifest.keys() != files | {name + '.asc' for name in files}:
        raise ValueError('Incomplete or unexpected release checksum paths')
    return manifest


def verify_public_file(name, expected, deadline):
    while True:
        try:
            with urllib.request.urlopen(CENTRAL + name, timeout=60) as stream:
                actual = sha256(stream)
            if actual != expected:
                raise ValueError('Published bytes do not match staging: ' + name)
            return
        except (urllib.error.URLError, TimeoutError) as error:
            if (isinstance(error, urllib.error.HTTPError)
                    and error.code not in (404, 429) and error.code < 500):
                raise
            if time.monotonic() >= deadline:
                raise
            time.sleep(10)


def validate_status(status, deployment, expected):
    coordinates = {urllib.parse.unquote(purl.split('?', 1)[0]) for purl in status.get('purls', [])}
    if status.get('deploymentId') != deployment or coordinates != expected:
        raise ValueError('Deployment ID or release coordinates do not match')
    return status['deploymentState']


def validate_progress(status, deployment):
    # Central may omit or rewrite purls once publishing starts; the coordinates
    # were pinned by validate_status before the publish request was issued.
    if status.get('deploymentId') != deployment:
        raise ValueError('Deployment ID does not match the verified staging deployment')
    return status['deploymentState']


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def publish(tag, deployment):
    if not re.fullmatch(DEPLOYMENT_PATTERN, deployment):
        raise ValueError('Invalid deployment ID')
    commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
    tagged = subprocess.check_output(['git', 'rev-parse', 'refs/tags/' + tag + '^{commit}'], text=True).strip()
    if commit != tagged or commit != os.environ['GITHUB_SHA']:
        raise ValueError('Checkout is not the exact release tag')
    expected = expected_coordinates(tag)

    token = base64.b64encode((os.environ['CENTRAL_USERNAME'] + ':'
                             + os.environ['CENTRAL_PASSWORD']).encode()).decode()
    opener = urllib.request.build_opener(NoRedirect())

    def call(path):
        request = urllib.request.Request('https://central.sonatype.com/api/v1/publisher/' + path,
                                        data=b'', headers={'Authorization': 'Bearer ' + token}, method='POST')
        try:
            with opener.open(request, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            raise RuntimeError('Central request failed: HTTP ' + str(error.code)) from None

    receipt = {'tag': tag, 'commit': commit, 'run_id': int(os.environ['GITHUB_RUN_ID']),
               'deployment_id': deployment, 'coordinates': sorted(expected)}
    path = Path('target/central-publication.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    status = json.loads(call('status?id=' + deployment))
    if status.get('deploymentState') == 'VALIDATED':
        state = validate_status(status, deployment, expected)
    else:
        state = validate_progress(status, deployment)
    receipt['prepublish_state'] = state
    path.write_text(json.dumps(receipt, indent=2) + '\n')
    if state == 'VALIDATED':
        call('deployment/' + deployment)
    elif state not in ('PUBLISHING', 'PUBLISHED'):
        raise ValueError('Deployment is not validated for publication: ' + state)

    deadline = time.monotonic() + 1200
    while True:
        status = json.loads(call('status?id=' + deployment))
        state = validate_progress(status, deployment)
        receipt['deployment_state'] = state
        path.write_text(json.dumps(receipt, indent=2) + '\n')
        print(json.dumps({'deployment_id': deployment, 'deployment_state': state}), flush=True)
        if state == 'PUBLISHED':
            return
        if state not in ('VALIDATED', 'PUBLISHING') or time.monotonic() >= deadline:
            raise RuntimeError('Publication not complete; inspect this deployment before retrying')
        time.sleep(5)


def main():
    tag = os.environ['RELEASE_TAG']
    files = expected_files(tag)
    operation = sys.argv[1]
    if operation == 'check-unpublished':
        check_unpublished(files)
    elif operation == 'verify-bundle':
        deployment = validated_deployment(Path(sys.argv[2]).read_text())
        manifest = verify_bundle(Path('target/central-publishing/central-bundle.zip'), files, verify_signature)
        Path('target/SHA256SUMS').write_text(''.join(f'{digest}  {name}\n' for name, digest in sorted(manifest.items())))
        with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
            print(f'deployment_id={deployment}', file=output)
        print(f'Verified {len(files)} signatures for deployment {deployment}')
    elif operation == 'verify-public':
        manifest = read_manifest(Path('SHA256SUMS'), files)
        deadline = time.monotonic() + 900
        with ThreadPoolExecutor(max_workers=4) as pool:
            tasks = [pool.submit(verify_public_file, name, digest, deadline) for name, digest in manifest.items()]
            for task in tasks:
                task.result()
        print(f'Verified {len(manifest)} public files against the signed staging bundle')
    elif (operation == 'publish' and os.environ.get('GITHUB_REPOSITORY') == REPOSITORY
          and os.environ.get('GITHUB_EVENT_NAME') == 'push'
          and os.environ.get('GITHUB_REF') == 'refs/tags/' + tag):
        publish(tag, os.environ['DEPLOYMENT_ID'])
    else:
        raise ValueError('Unexpected release operation or publication context')


if __name__ == '__main__':
    main()
