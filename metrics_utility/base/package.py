import base64
import json
import os
import pathlib
import tarfile

from abc import abstractmethod

import requests

from metrics_utility.logger import logger

from .collection_data_status import CollectionDataStatus
from .collection_manifest import CollectionManifest


class Package:
    """
    Abstract class
    Package serves for managing one tarball and shipping it to the cloud.
    Abstract methods has to be implemented, as well as:
    - CERT_PATH - path to auth certificate (for POST request to cloud), if not development mode
    - PAYLOAD_CONTENT_TYPE - registered in ingress-service in cloud
    - MAX_DATA_SIZE - defaults to 200MB (upload limit is 100MB, so it expects 50% compression rate)

    See the README.md and tests/functional/test_gathering.py to see how are packages used
    """

    CERT_PATH = '/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem'
    # i.e. "application/vnd.redhat.tower.tower_payload+tgz"
    PAYLOAD_CONTENT_TYPE = 'application/vnd.redhat.TODO+tgz'

    SHIPPING_AUTH_USERPASS = 'user-pass'
    SHIPPING_AUTH_S3_USERPASS = 'user-pass-s3'
    SHIPPING_AUTH_IDENTITY = 'x-rh-identity'  # Development mode only
    SHIPPING_AUTH_CERTIFICATES = 'mutual-tls'  # Mutual TLS

    DEFAULT_RHSM_CERT_FILE = '/etc/pki/consumer/cert.pem'
    DEFAULT_RHSM_KEY_FILE = '/etc/pki/consumer/key.pem'

    """
    Some tables can be *very* large, and we have a 100MB upload limit.

    Split large table dumps at dump time into a series of files.
    """
    MAX_DATA_SIZE = 200 * 1048576

    def __init__(self, collector):
        self.collector = collector
        self.collections = []
        self.collection_keys = []
        self.data_collection_status = CollectionDataStatus(self.collector, self)
        self.manifest = CollectionManifest(collector)
        self.processed = False
        self.shipping_successful = None
        self.tar_path = None
        self.total_data_size = 0

    @classmethod
    def get_max_data_size(cls):
        return cls.MAX_DATA_SIZE

    def add_collection(self, collection):
        self.collections.append(collection)
        self.collection_keys.append(collection.key)
        self.total_data_size = self.total_data_size + collection.data_size()

    def is_key_used(self, key):
        return key in self.collection_keys

    def delete_collected_files(self):
        for collection in self.collections:
            collection.cleanup()

    @abstractmethod
    def get_ingress_url(self):
        """URL of cloud's upload URL"""

    @abstractmethod
    def get_s3_configured(self):
        """URL of cloud's upload URL"""

    def has_free_space(self, requested_size):
        return self.total_data_size + requested_size <= self.get_max_data_size()

    def is_shipping_configured(self):
        if not self.tar_path:
            logger.error('Insights for Ansible Automation Platform TAR not found')
            return False

        if not os.path.exists(self.tar_path):
            logger.error(f'Insights for Ansible Automation Platform TAR {self.tar_path} not found')
            return False

        if 'Error:' in str(self.tar_path):
            return False

        if self.shipping_auth_mode() == self.SHIPPING_AUTH_USERPASS:
            if not self.get_ingress_url():
                logger.error('AUTOMATION_ANALYTICS_URL is not set')
                return False

            if not self._get_rh_user():
                logger.error('REDHAT_USERNAME is not set')
                return False

            if not self._get_rh_password():
                logger.error('REDHAT_PASSWORD is not set')
                return False

        if self.shipping_auth_mode() == self.SHIPPING_AUTH_S3_USERPASS:
            return self._s3_shipping_configured()

        return True

    def _s3_shipping_configured(self):
        if not self.get_s3_configured():
            logger.error('S3 configuration is not set')
            return False

        if not self._get_rh_user():
            logger.error('aws_access_key_id is not set')
            return False

        if not self._get_rh_password():
            logger.error('aws_secret_access_key is not set')
            return False

        if not self._get_rh_region():
            logger.error('aws_region is not set')
            return False

        if not self._get_rh_bucket():
            logger.error('aws_bucket is not set')
            return False

        return True

    def make_tgz(self):
        target = self.collector.tmp_dir.parent
        # Name the archive after the last collection up front ('unknown' when there is
        # none) instead of writing an '-unknown' placeholder and renaming afterwards.
        try:
            tarname_base = self._tarname_base()
            key = self.collections[-1].key if self.collections else 'unknown'
            path = pathlib.Path(target)
            index = len(list(path.glob(f'{tarname_base}-*.*')))
        except Exception as e:
            logger.exception(f'Failed to write analytics archive file: {e}')
            return False
        while True:
            tarname = f'{tarname_base}-{index}-{key}.tar.gz'
            tarpath = target.joinpath(tarname)
            try:
                tar = tarfile.open(tarpath, 'x:gz')
            except FileExistsError:
                # An archive with the derived name already exists (e.g. index gaps); try the next index.
                index += 1
                continue
            except Exception as e:
                logger.exception(f'Failed to write analytics archive file: {e}')
                return False

            try:
                with tar:
                    for collection in self.collections:
                        self._collection_to_tar(tar, collection)

                    self._config_to_tar(tar)

                    self._data_collection_status_to_tar(tar)

                    self._manifest_to_tar(tar)

                    self.tar_path = tar.name

                return True
            except Exception as e:
                logger.exception(f'Failed to write analytics archive file: {e}')
                self.tar_path = None
                # tarpath was created exclusively by this invocation, so the incomplete
                # archive is invocation-owned and safe to remove.
                try:
                    tarpath.unlink()
                except OSError as cleanup_error:
                    logger.error(f'Failed to remove incomplete analytics archive {tarpath}: {cleanup_error}')
                return False

    def ship(self):
        """
        Ship gathered metrics to the Insights API
        """
        if not self.is_shipping_configured():
            self.shipping_successful = False
            return False

        logger.debug(f'shipping analytics file: {self.tar_path}')

        with open(self.tar_path, 'rb') as f:
            files = {
                'file': (
                    os.path.basename(self.tar_path),
                    f,
                    self._payload_content_type(),
                )
            }
            s = requests.Session()
            if self.shipping_auth_mode() == self.SHIPPING_AUTH_CERTIFICATES:
                # as a single file (containing the private key and the certificate) or
                # as a tuple of both files paths (cert_file, keyfile)
                s.cert = self._get_client_certificates()

            s.headers = self._get_http_request_headers()
            s.headers.pop('Content-Type')

            if self.shipping_auth_mode() == self.SHIPPING_AUTH_IDENTITY:
                s.headers['x-rh-identity'] = self._get_x_rh_identity()

            url = self.get_ingress_url()
            self.shipping_successful = self._send_data(url, files, s)

        return self.shipping_successful

    def shipping_auth_mode(self):
        return self.SHIPPING_AUTH_USERPASS

    def update_last_gathered_entries(self, updates_dict):
        if self.shipping_successful:
            for collection in self.collections:
                collection.update_last_gathered_entries(updates_dict)

    #
    # Private methods ---------------------------
    #

    def _collection_to_tar(self, tar, collection):
        try:
            if not collection.is_empty():
                collection.add_to_tar(tar)
                self.manifest.add_collection(collection)
        except Exception as e:
            logger.exception(f'Could not generate metric {collection.filename}: {e}')
            return

    def _send_data(self, url, files, session):
        if self.shipping_auth_mode() == self.SHIPPING_AUTH_USERPASS:
            response = session.post(
                url,
                files=files,
                verify=self.CERT_PATH,
                auth=(self._get_rh_user(), self._get_rh_password()),
                headers=session.headers,
                timeout=(31, 31),
            )
        else:
            response = session.post(url, files=files, headers=session.headers, timeout=(31, 31))

        # Accept 2XX status_codes
        if response.status_code >= 300:
            logger.error(f'Upload failed with status {response.status_code}, {response.text}')
            return False

        return True

    def _config_to_tar(self, tar):
        if self.collector.collections['config'] is None:
            logger.error("'config' collector data is missing, and is required to ship.")
            return False
        else:
            self._collection_to_tar(tar, self.collector.collections['config'])

        return True

    @abstractmethod
    def _get_http_request_headers(self):
        """Optional HTTP headers for POST request to get_ingress_url() URL
        :return: dict()
        """

    @abstractmethod
    def _get_rh_user(self):
        """Auth: username for HTTP POST request to cloud.
        shipping_auth_mode() must return SHIPPING_AUTH_USERPASS (default)
        """

    @abstractmethod
    def _get_rh_password(self):
        """Auth: password for HTTP POST request to cloud.
        shipping_auth_mode() must return SHIPPING_AUTH_USERPASS (default)
        """

    @abstractmethod
    def _get_rh_region(self):
        """s3: The region that boto3 will connect to"""

    @abstractmethod
    def _get_rh_bucket(self):
        """s3: The bucket that boto3 will use"""

    def _get_client_certificates(self):
        """Auth: get client certificate and key, by default we use the RHSM certs
        :return: string or tuple of 2 strings
        """
        return (self.DEFAULT_RHSM_CERT_FILE, self.DEFAULT_RHSM_KEY_FILE)

    def _get_x_rh_identity(self):
        """Auth: x-rh-identity header for HTTP POST request to cloud
        Optional, if shipping_auth_mode() redefined to SHIPPING_AUTH_IDENTITY
        """
        identity = {
            'identity': {
                'type': 'User',
                'account_number': '0000001',
                'user': {'is_org_admin': True},
                'internal': {'org_id': '000001'},
            }
        }
        identity = base64.b64encode(json.dumps(identity).encode('utf8'))
        return identity

    def _data_collection_status_to_tar(self, tar):
        try:
            self.data_collection_status.gather()
            self.data_collection_status.add_to_tar(tar)
            self.manifest.add_collection(self.data_collection_status)
        except Exception as e:
            logger.exception(f'Could not generate {self.data_collection_status.filename}: {e}')

    def _manifest_to_tar(self, tar):
        try:
            self.manifest.gather()
            self.manifest.add_to_tar(tar)
            self.add_collection(self.manifest)
        except Exception as e:
            logger.exception(f'Could not generate {self.manifest.filename}: {e}')

    def _payload_content_type(self):
        return self.PAYLOAD_CONTENT_TYPE

    def _tarname_base(self):
        timestamp = self.collector.gather_until
        return f'analytics-{timestamp.strftime("%Y-%m-%d-%H%M%S%z")}'
