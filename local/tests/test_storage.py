from dataclasses import replace

from vidpipe.config import cfg
from vidpipe.storage import client_kwargs


def test_custom_endpoint_uses_static_keys_and_path_style():
    kw = client_kwargs(replace(cfg, s3_endpoint="http://s3:9000", s3_access_key="a", s3_secret_key="b"))
    assert kw["endpoint_url"] == "http://s3:9000"
    assert (kw["aws_access_key_id"], kw["aws_secret_access_key"]) == ("a", "b")
    assert kw["config"].s3["addressing_style"] == "path"


def test_empty_endpoint_means_aws_with_default_credentials():
    kw = client_kwargs(replace(cfg, s3_endpoint="", s3_access_key="leftover", s3_region="ap-southeast-1"))
    assert kw == {"region_name": "ap-southeast-1"}      # no endpoint, no keys: instance role or profile
