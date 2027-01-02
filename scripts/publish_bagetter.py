#!/usr/bin/env python3
"""Publish an approved immutable release batch; preflight every package before writes."""
import argparse
import hashlib
import json
from pathlib import Path
import ssl
import subprocess
import urllib.error
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile


def digest(data):
    return hashlib.sha256(data).hexdigest()


def validate(manifest, directory):
    packages = []
    identities = set()
    for item in manifest['packages']:
        data = (directory / item['asset']).read_bytes()
        with zipfile.ZipFile(directory / item['asset']) as archive:
            specs = [n for n in archive.namelist() if n.endswith('.nuspec')]
            if len(specs) != 1:
                raise ValueError('Expected exactly one nuspec')
            metadata = ET.fromstring(archive.read(specs[0])).find('{*}metadata')
            identity = (metadata.find('{*}id').text, metadata.find('{*}version').text)
        if identity != (item['id'], item['version']) or digest(data) != item['sha256']:
            raise ValueError('Asset identity or digest mismatch: ' + item['asset'])
        if identity in identities:
            raise ValueError('Duplicate package identity')
        identities.add(identity)
        packages.append((item, data))
    expected = {'EventSourcing', 'EventSourcing.Compatibility', 'EventSourcing.DependencyInjection', 'EventSourcing.Storage.Json'}
    if {i[0] for i in identities} != expected or len(packages) != 4:
        raise ValueError('Expected complete four-package delivery')
    return packages


def publish(packages, get, put):
    missing = []
    # Complete read-only preflight. Never publish a prefix before validating the rest.
    for item, data in packages:
        existing = get(item)
        if existing is None:
            missing.append((item, data))
        elif existing != data:
            raise ValueError('Registry conflict; no publication: ' + item['id'])
        else:
            print('Identical:', item['id'], item['version'])
    print('Missing before publication:', ', '.join(i['id'] for i, _ in missing) or 'none', flush=True)
    for item, data in missing:
        put(item, data)
        if get(item) != data:
            raise ValueError('Post-publication mismatch: ' + item['id'])
    for item, data in packages:
        if get(item) != data:
            raise ValueError('Final verification failed: ' + item['id'])
        print(item['sha256'], item['asset'], flush=True)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError('Registry redirect refused')


class Registry:
    def __init__(self, registry_url, ca, compose_directory):
        parsed = urllib.parse.urlsplit(registry_url)
        if parsed.scheme != 'https' or not parsed.hostname or parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment:
            raise ValueError('Registry URL must be HTTPS without credentials, query or fragment')
        self.url = registry_url.rstrip('/')
        self.compose_directory = compose_directory
        self.context = ssl.create_default_context(cafile=ca)
        self.opener = urllib.request.build_opener(NoRedirect(), urllib.request.HTTPSHandler(context=self.context))
        self.key = None

    def get(self, item):
        name, version = item['id'].lower(), item['version'].lower()
        url = f'{self.url}/v3/package/{name}/{version}/{name}.{version}.nupkg'
        try:
            with self.opener.open(url, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise RuntimeError(f'Registry read failed: HTTP {error.code}') from None

    def put(self, item, data):
        if self.key is None:
            self.key = subprocess.check_output(['docker', 'compose', 'exec', '-T', 'bagetter', 'cat', '/run/secrets/ApiKey'], cwd=self.compose_directory, stdin=subprocess.DEVNULL).decode().strip()
            if not self.key:
                raise RuntimeError('Empty publication credential')
        # Key remains in process memory, never command arguments or receipts.
        boundary = 'pme-nuget-upload'
        body = (f'--{boundary}\r\nContent-Disposition: form-data; name="package"; filename="{item["asset"]}"\r\nContent-Type: application/octet-stream\r\n\r\n').encode() + data + f'\r\n--{boundary}--\r\n'.encode()
        request = urllib.request.Request(self.url + '/api/v2/package', data=body, method='PUT', headers={'X-NuGet-ApiKey': self.key, 'Content-Type': 'multipart/form-data; boundary=' + boundary})
        try:
            with self.opener.open(request, timeout=60) as response:
                response.read()
        except urllib.error.HTTPError as error:
            if error.code != 409 or self.get(item) != data:
                raise RuntimeError(f'Publication failed: HTTP {error.code}') from None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--delivery-ref', required=True)
    parser.add_argument('--assets', type=Path, required=True)
    parser.add_argument('--registry', required=True)
    parser.add_argument('--ca', type=Path, required=True)
    parser.add_argument('--compose-directory', type=Path, required=True)
    args = parser.parse_args()
    registry = Registry(args.registry, args.ca, args.compose_directory)
    manifest = json.loads((Path(__file__).resolve().parents[1] / 'deliveries/v0.3.0.json').read_text())
    if args.delivery_ref not in (manifest['tag'], manifest['commit']):
        raise ValueError('Unapproved delivery reference')
    actual = subprocess.check_output(['gh', 'api', 'repos/GaelOn/EventSourcing/git/ref/tags/' + manifest['tag'], '--jq', '.object.sha'], text=True).strip()
    if actual != manifest['commit']:
        raise ValueError('Release tag moved; publication refused')
    args.assets.mkdir(parents=True, exist_ok=True)
    subprocess.run(['gh', 'release', 'download', manifest['tag'], '--repo', 'GaelOn/EventSourcing', '--pattern', '*.nupkg', '--dir', str(args.assets), '--clobber'], check=True)
    packages = validate(manifest, args.assets)
    publish(packages, registry.get, registry.put)


if __name__ == '__main__':
    main()
