import importlib.util
from pathlib import Path
import unittest
spec = importlib.util.spec_from_file_location('publisher', Path(__file__).resolve().parents[2] / 'scripts/publish_bagetter.py')
publisher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publisher)

class BatchTests(unittest.TestCase):
    def setUp(self):
        self.packages = [({'id': str(n), 'version':'1', 'sha256':'hash', 'asset':str(n)}, bytes([n])) for n in range(4)]
        self.registry = {}
        self.writes = []
    def get(self, item): return self.registry.get(item['id'])
    def put(self, item, data):
        self.writes.append(item['id']); self.registry[item['id']] = data
    def test_conflict_last_package_prevents_all_writes(self):
        self.registry['3'] = b'conflict'
        with self.assertRaises(ValueError): publisher.publish(self.packages, self.get, self.put)
        self.assertEqual([], self.writes)
    def test_identical_skips_and_missing_complete(self):
        self.registry['0'] = bytes([0])
        publisher.publish(self.packages, self.get, self.put)
        self.assertEqual(['1','2','3'], self.writes)
        publisher.publish(self.packages, self.get, self.put)
        self.assertEqual(['1','2','3'], self.writes)
    def test_interrupted_after_accepted_write_resumes(self):
        def interrupted(item, data):
            self.put(item, data)
            raise OSError('lost response')
        with self.assertRaises(OSError): publisher.publish(self.packages, self.get, interrupted)
        publisher.publish(self.packages, self.get, self.put)
        self.assertEqual(['0','1','2','3'], self.writes)
    def test_post_write_difference_fails(self):
        with self.assertRaises(ValueError): publisher.publish(self.packages, self.get, lambda i,d: None)

class RegistryConfigurationTests(unittest.TestCase):
    def test_requires_https_without_embedded_credentials(self):
        for url in ('http://example.invalid', 'https://user:pass@example.invalid',
                    'https://@example.invalid', 'https://example.invalid?key=value',
                    'https://example.invalid#fragment', 'https://'):
            with self.subTest(url=url), self.assertRaises(ValueError):
                publisher.Registry(url, None, Path('.'))

    def test_registry_configuration_is_supplied_explicitly(self):
        registry = publisher.Registry('https://example.invalid/', None, Path('.'))
        self.assertEqual('https://example.invalid', registry.url)
        self.assertEqual(Path('.'), registry.compose_directory)

if __name__ == '__main__': unittest.main()
