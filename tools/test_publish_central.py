#!/usr/bin/env python3
"""Exercise release identity checks without network access or credentials."""
import importlib.util
from io import BytesIO
from pathlib import Path
import tempfile
import unittest
import urllib.error
from unittest.mock import patch
from zipfile import ZipFile

spec = importlib.util.spec_from_file_location('publish_central', Path(__file__).with_name('publish-central.py'))
publish = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publish)


class PublicationIdentityTest(unittest.TestCase):
    def test_accepts_parent_and_five_runtime_coordinates(self):
        expected = publish.expected_coordinates('v1.0.2')
        self.assertEqual(6, len(expected))
        self.assertIn('pkg:maven/com.aliyun.odps/flink-connector-maxcompute@1.0.2-1.18', expected)
        self.assertIn('pkg:maven/com.aliyun.odps/flink-connector-maxcompute@1.0.2-1.20', expected)
        self.assertIn('pkg:maven/com.aliyun.odps/flink-connector-maxcompute@1.0.2-2.4', expected)

    def test_rejects_mutable_or_malformed_versions(self):
        for tag in ('main', 'v1.0.2-SNAPSHOT', '../v1.0.2', 'v1.0'):
            with self.assertRaises(ValueError):
                publish.expected_coordinates(tag)

    def test_rejects_incomplete_or_wrong_release_bundles(self):
        expected = publish.expected_coordinates('v1.0.2')
        status = {'deploymentId': 'deployment', 'deploymentState': 'VALIDATED', 'purls': list(expected)}
        self.assertEqual('VALIDATED', publish.validate_status(status, 'deployment', expected))
        for purls in (list(expected)[:-1], list(publish.expected_coordinates('v1.0.0'))):
            with self.assertRaises(ValueError):
                publish.validate_status(dict(status, purls=purls), 'deployment', expected)
        with self.assertRaises(ValueError):
            publish.validate_status(status, 'another-deployment', expected)

    def test_requires_one_validated_deployment(self):
        deployment = 'dd36e49c-7d6f-4fa7-9763-53a7303f596b'
        log = f'Deployment {deployment} has been validated'
        self.assertEqual(deployment, publish.validated_deployment(log))
        for invalid in ('', log + '\n' + log.replace('dd36e49c', 'aa36e49c')):
            with self.assertRaises(ValueError):
                publish.validated_deployment(invalid)

    def test_requires_and_verifies_every_exact_bundle_file(self):
        files = publish.expected_files('v1.0.3')
        self.assertEqual(31, len(files))
        valid = files | {name + '.asc' for name in files}
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory) / 'central-bundle.zip'
            for names in (valid, files, valid | {'../unexpected'}):
                with ZipFile(bundle, 'w') as archive:
                    for name in names:
                        archive.writestr(name, name)
                if names != valid:
                    with self.assertRaises(ValueError):
                        publish.verify_bundle(bundle, files, lambda *_: self.fail('Unexpected signature check'))
                else:
                    with patch.object(publish, 'verify_signature') as verify:
                        manifest = publish.verify_bundle(bundle, files, verify)
                    self.assertEqual(31, verify.call_count)
                    self.assertEqual(valid, manifest.keys())
                    with self.assertRaisesRegex(ValueError, 'Bad signature'):
                        with patch.object(publish, 'verify_signature', side_effect=ValueError('Bad signature')):
                            publish.verify_bundle(bundle, files, publish.verify_signature)

    def test_rejects_already_public_coordinates_before_upload(self):
        files = publish.expected_files('v1.0.3')
        with patch.object(publish.urllib.request, 'urlopen'):
            with self.assertRaisesRegex(ValueError, 'already public'):
                publish.check_unpublished(files)
        missing = urllib.error.HTTPError('', 404, 'Not found', {}, None)
        with patch.object(publish.urllib.request, 'urlopen', side_effect=missing) as request:
            publish.check_unpublished(files)
            self.assertEqual(6, request.call_count)

    def test_fails_if_published_bytes_differ(self):
        with patch.object(publish.urllib.request, 'urlopen', return_value=BytesIO(b'changed')):
            with self.assertRaisesRegex(ValueError, 'do not match'):
                publish.verify_public_file('artifact.jar', '0' * 64, 0)

    def test_pins_primary_signing_fingerprint(self):
        for fingerprint in (publish.FINGERPRINT, '0' * 40):
            with patch.object(publish.subprocess, 'check_output',
                              return_value=f'[GNUPG:] VALIDSIG subkey other-fields {fingerprint}'):
                if fingerprint == publish.FINGERPRINT:
                    publish.verify_signature(Path('artifact.jar'), Path('artifact.jar.asc'))
                else:
                    with self.assertRaisesRegex(ValueError, 'Unexpected release signer'):
                        publish.verify_signature(Path('artifact.jar'), Path('artifact.jar.asc'))

    def test_progress_tolerates_rewritten_purls_but_pins_deployment(self):
        for state in ('PUBLISHING', 'PUBLISHED'):
            for purls in ([], ['pkg:maven/com.aliyun.odps/other@1.0.2']):
                status = {'deploymentId': 'deployment', 'deploymentState': state, 'purls': purls}
                self.assertEqual(state, publish.validate_progress(status, 'deployment'))
        with self.assertRaises(ValueError):
            publish.validate_progress({'deploymentId': 'another', 'deploymentState': 'PUBLISHED'},
                                      'deployment')


if __name__ == '__main__':
    unittest.main()
