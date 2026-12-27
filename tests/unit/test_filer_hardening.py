"""Tests of the filer pod's hardening and of how it gets FTP and S3 credentials."""

import decimal
import logging
from typing import Any

from kubernetes import client
import pytest

from tesk_core import filer_class, path
from tesk_core.filer_class import (
    DEFAULT_POD_SECURITY_CONTEXT,
    DEFAULT_RESOURCES,
    DEFAULT_SECURITY_CONTEXT,
    Filer,
)

SETTINGS = (
    "FILER_POD_SECURITY_CONTEXT",
    "FILER_SECURITY_CONTEXT",
    "FILER_RESOURCES",
    "TESK_FTP_SECRET_NAME",
    "TESK_FTP_HOSTS",
    "TESK_S3_SECRET_NAME",
)


@pytest.fixture(autouse=True)
def no_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unset the settings of the filer pod in the environment.

    Args:
        monkeypatch: The fixture that restores the environment afterwards.
    """
    for name in SETTINGS:
        monkeypatch.delenv(name, raising=False)


def pod_spec(filer: Filer) -> dict[str, Any]:
    """Get the spec of the filer's pod.

    Args:
        filer: The filer job.

    Returns:
        The pod spec.
    """
    spec: dict[str, Any] = filer.spec["spec"]["template"]["spec"]
    return spec


def env_entry(filer: Filer, name: str) -> dict[str, Any]:
    """Get an environment entry of the filer's container.

    Args:
        filer: The filer job.
        name: Name of the variable.

    Returns:
        The entry.
    """
    return next(var for var in filer.getEnv() if var["name"] == name)


def test_default_hardening() -> None:
    """Test that the filer pod meets the `restricted` Pod Security Standard."""
    filer = Filer("name", {"a": 1})

    spec = pod_spec(filer)
    assert spec["securityContext"] == {
        "runAsNonRoot": True,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    assert filer.getContainer(0)["securityContext"] == {
        "allowPrivilegeEscalation": False,
        "capabilities": {"drop": ["ALL"]},
        "readOnlyRootFilesystem": True,
    }
    assert spec["automountServiceAccountToken"] is False


def test_default_resources() -> None:
    """Test that the filer has requests and limits of CPU and memory.

    So that a namespace with a `ResourceQuota` on `limits.cpu` or
    `limits.memory` accepts its pods, with requests below the limits.
    """
    filer = Filer("name", {"a": 1})

    assert filer.getContainer(0)["resources"] == {
        "requests": {"cpu": "100m", "memory": "128Mi"},
        "limits": {"cpu": "1", "memory": "512Mi"},
    }
    validate = getattr(client.V1ResourceRequirements, "model_validate", None)
    if validate is not None:
        validate(DEFAULT_RESOURCES)


def test_pod_labels() -> None:
    """Test that filer pods have labels to select them by, as documented."""
    filer = Filer("name", {"a": 1})

    labels = filer.get_spec("inputs")["spec"]["template"]["metadata"]["labels"]
    assert labels == {
        "app.kubernetes.io/component": "filer",
        "app.kubernetes.io/part-of": "tesk",
    }


def test_job_labels() -> None:
    """Test that the filer's job has the task's label, as executor jobs do.

    Only the job: its pods keep the labels of `test_pod_labels`.
    """
    filer = Filer("task-1-filer", {"a": 1}, task_name="task-1")

    for mode in ("inputs", "outputs"):
        spec = filer.get_spec(mode)
        assert spec["metadata"]["labels"] == {"taskmaster-name": "task-1"}
        assert "taskmaster-name" not in spec["spec"]["template"]["metadata"]["labels"]
    assert "labels" not in Filer("name", {"a": 1}).get_spec("inputs")["metadata"]


def test_writable_tmp() -> None:
    """Test that the filer gets a writable `/tmp` on its read-only root."""
    filer = Filer("name", {"a": 1})

    assert {"name": "tmp", "mountPath": "/tmp"} in filer.getVolumeMounts()
    assert {"name": "tmp", "emptyDir": {}} in filer.getVolumes()


@pytest.mark.parametrize("base", ["/tmp", "/tmp/"])
def test_tmp_is_the_shared_volume(monkeypatch: pytest.MonkeyPatch, base: str) -> None:
    """Test that `/tmp` isn't mounted twice if the shared volume is there.

    Kubernetes rejects pods with two mounts at one path.
    """
    monkeypatch.setattr(path, "HOST_BASE_PATH", "/data")
    monkeypatch.setattr(path, "CONTAINER_BASE_PATH", base)
    monkeypatch.setattr(path, "TRANSFER_PVC_NAME", "transfer-pvc")

    filer = Filer("name", {"a": 1})

    names = [mount["name"] for mount in filer.getVolumeMounts()]
    assert "transfer-volume" in names
    assert "tmp" not in names
    assert all(volume["name"] != "tmp" for volume in filer.getVolumes())


def test_tmp_below_the_shared_volume(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that `/tmp` is mounted with a shared volume below it."""
    monkeypatch.setattr(path, "HOST_BASE_PATH", "/data")
    monkeypatch.setattr(path, "CONTAINER_BASE_PATH", "/tmp/transfer")
    monkeypatch.setattr(path, "TRANSFER_PVC_NAME", "transfer-pvc")

    filer = Filer("name", {"a": 1})

    assert {"name": "tmp", "mountPath": "/tmp"} in filer.getVolumeMounts()


def test_snake_case_fields_become_camel_case(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that the manifest gets the fields that the API server knows.

    The client's models also take snake_case names, which the API server
    would drop with a warning only.
    """
    if not hasattr(client.V1SecurityContext, "model_validate"):
        pytest.skip("the Kubernetes client has no pydantic models (before 37)")
    monkeypatch.setenv(
        "FILER_SECURITY_CONTEXT",
        '{"run_as_user": 1000, "read_only_root_filesystem": true,'
        ' "seccomp_profile": {"type": "RuntimeDefault"}}',
    )

    filer = Filer("name", {"a": 1})

    assert filer.getContainer(0)["securityContext"] == {
        "runAsUser": 1000,
        "readOnlyRootFilesystem": True,
        "seccompProfile": {"type": "RuntimeDefault"},
    }


def test_defaults_are_copies() -> None:
    """Test that changing one filer's contexts changes no other's."""
    filer = Filer("name", {"a": 1})
    filer.getContainer(0)["securityContext"]["capabilities"]["drop"].append("X")
    pod_spec(filer)["securityContext"]["seccompProfile"]["type"] = "X"

    filer.getContainer(0)["resources"]["limits"]["cpu"] = "X"

    other = Filer("other", {"a": 1})

    assert other.getContainer(0)["securityContext"] == DEFAULT_SECURITY_CONTEXT
    assert pod_spec(other)["securityContext"] == DEFAULT_POD_SECURITY_CONTEXT
    assert other.getContainer(0)["resources"] == DEFAULT_RESOURCES
    assert DEFAULT_SECURITY_CONTEXT["capabilities"] == {"drop": ["ALL"]}
    assert DEFAULT_RESOURCES["limits"]["cpu"] == "1"


@pytest.mark.parametrize(
    "value",
    [
        # Not quantities
        '{"limits": {"cpu": "one"}}',
        '{"requests": {"memory": "1 Gi"}}',
        '{"limits": {"memory": ""}}',
        '{"limits": {"memory": "1e"}}',
        # Numbers, not strings
        '{"limits": {"cpu": 1}}',
        # Requests above their limits, which the API server would refuse
        # for each filer pod
        '{"requests": {"cpu": "2"}, "limits": {"cpu": "1"}}',
        '{"requests": {"memory": "1Gi"}, "limits": {"memory": "512Mi"}}',
    ],
)
def test_invalid_resources_keep_default(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, value: str
) -> None:
    """Test that resources that Kubernetes would refuse log an error.

    Checked when the taskmaster starts the filer, also with clients without
    pydantic models; the default stays.
    """
    monkeypatch.setenv("FILER_RESOURCES", value)

    with caplog.at_level(logging.ERROR):
        filer = Filer("name", {"a": 1})

    assert filer.getContainer(0)["resources"] == DEFAULT_RESOURCES
    assert "FILER_RESOURCES" in caplog.text


def test_resources_with_valid_quantities(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that quantities in every notation, and equal limits, are kept.

    Requests without limits, or limits without requests, are kept too: the
    API server, or a `LimitRange`, fills in the others.
    """
    value = (
        '{"requests": {"cpu": "0.5", "memory": "1e9", "ephemeral-storage": "1G"},'
        ' "limits": {"cpu": "500m", "memory": "1e9", "nvidia.com/gpu": "1"}}'
    )
    monkeypatch.setenv("FILER_RESOURCES", value)

    filer = Filer("name", {"a": 1})

    assert filer.getContainer(0)["resources"] == {
        "requests": {"cpu": "0.5", "memory": "1e9", "ephemeral-storage": "1G"},
        "limits": {"cpu": "500m", "memory": "1e9", "nvidia.com/gpu": "1"},
    }


def test_contexts_and_resources_from_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that the settings replace the contexts and set the resources."""
    monkeypatch.setenv(
        "FILER_POD_SECURITY_CONTEXT", ' {"runAsUser": 1000, "fsGroup": 1000} '
    )
    monkeypatch.setenv("FILER_SECURITY_CONTEXT", '{"readOnlyRootFilesystem": false}')
    monkeypatch.setenv(
        "FILER_RESOURCES",
        '{"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"memory": "1Gi"}}',
    )

    filer = Filer("name", {"a": 1})

    assert pod_spec(filer)["securityContext"] == {"runAsUser": 1000, "fsGroup": 1000}
    assert filer.getContainer(0)["securityContext"] == {"readOnlyRootFilesystem": False}
    assert filer.getContainer(0)["resources"] == {
        "requests": {"cpu": "100m", "memory": "128Mi"},
        "limits": {"memory": "1Gi"},
    }


def test_empty_object_removes_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that `{}` leaves a context out, e.g. for the cluster's defaults."""
    monkeypatch.setenv("FILER_POD_SECURITY_CONTEXT", "{}")
    monkeypatch.setenv("FILER_SECURITY_CONTEXT", "{}")
    monkeypatch.setenv("FILER_RESOURCES", "{}")

    filer = Filer("name", {"a": 1})

    assert "securityContext" not in pod_spec(filer)
    assert "securityContext" not in filer.getContainer(0)
    assert "resources" not in filer.getContainer(0)


@pytest.mark.parametrize("value", ["", "  "])
def test_empty_setting_keeps_default(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """Test that an empty setting counts as unset."""
    monkeypatch.setenv("FILER_POD_SECURITY_CONTEXT", value)
    monkeypatch.setenv("FILER_SECURITY_CONTEXT", value)
    monkeypatch.setenv("FILER_RESOURCES", value)

    filer = Filer("name", {"a": 1})

    assert pod_spec(filer)["securityContext"] == DEFAULT_POD_SECURITY_CONTEXT
    assert filer.getContainer(0)["securityContext"] == DEFAULT_SECURITY_CONTEXT
    assert filer.getContainer(0)["resources"] == DEFAULT_RESOURCES


@pytest.mark.parametrize("value", ["runAsNonRoot: true", "[]", '"text"', "null"])
def test_setting_not_an_object_keeps_default(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, value: str
) -> None:
    """Test that a setting that isn't a JSON object logs an error.

    The defaults stay.
    """
    for name in SETTINGS[:3]:
        monkeypatch.setenv(name, value)

    with caplog.at_level(logging.ERROR):
        filer = Filer("name", {"a": 1})

    assert pod_spec(filer)["securityContext"] == DEFAULT_POD_SECURITY_CONTEXT
    assert filer.getContainer(0)["securityContext"] == DEFAULT_SECURITY_CONTEXT
    assert filer.getContainer(0)["resources"] == DEFAULT_RESOURCES
    for name in SETTINGS[:3]:
        assert any(name in record.getMessage() for record in caplog.records), name


@pytest.mark.parametrize(
    ("name", "model", "value"),
    [
        # Wrong types and unknown fields, of each setting's own model
        ("FILER_POD_SECURITY_CONTEXT", client.V1PodSecurityContext, '{"fsGroup": "x"}'),
        (
            "FILER_POD_SECURITY_CONTEXT",
            client.V1PodSecurityContext,
            '{"runAsNonroot": true}',
        ),
        (
            "FILER_POD_SECURITY_CONTEXT",
            client.V1PodSecurityContext,
            '{"allowPrivilegeEscalation": false}',
        ),
        ("FILER_SECURITY_CONTEXT", client.V1SecurityContext, '{"privileged": "maybe"}'),
        ("FILER_SECURITY_CONTEXT", client.V1SecurityContext, '{"fsGroup": 1000}'),
        ("FILER_RESOURCES", client.V1ResourceRequirements, '{"limits": 5}'),
        # Quantities must be strings, as documented
        ("FILER_RESOURCES", client.V1ResourceRequirements, '{"limits": {"cpu": 1}}'),
        ("FILER_RESOURCES", client.V1ResourceRequirements, '{"limit": {"cpu": "1"}}'),
    ],
)
def test_setting_invalid_for_model_keeps_default(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    name: str,
    model: type,
    value: str,
) -> None:
    """Test that an object that isn't valid for its model logs an error.

    Checked with the Kubernetes client's pydantic models (from 37); the
    default stays.
    """
    if not hasattr(model, "model_validate"):
        pytest.skip("the Kubernetes client has no pydantic models (before 37)")
    monkeypatch.setenv(name, value)

    with caplog.at_level(logging.ERROR):
        filer = Filer("name", {"a": 1})

    assert pod_spec(filer)["securityContext"] == DEFAULT_POD_SECURITY_CONTEXT
    assert filer.getContainer(0)["securityContext"] == DEFAULT_SECURITY_CONTEXT
    assert filer.getContainer(0)["resources"] == DEFAULT_RESOURCES
    assert name in caplog.text
    assert model.__name__ in caplog.text


def test_unvalidated_without_pydantic_models(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that objects are only parsed with models without `model_validate`.

    Kubernetes clients before 37 have no pydantic models; the API server
    checks the fields then.
    """

    class Model:
        """A model without `model_validate`."""

    monkeypatch.setenv("SOME_SETTING", '{"unknownField": 1}')

    assert filer_class._object_setting("SOME_SETTING", Model, None) == {
        "unknownField": 1
    }


def test_ftp_credentials_from_secret(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Test that the filer references the secret, without the credentials."""
    monkeypatch.setenv("TESK_FTP_SECRET_NAME", " tesk-ftp ")
    filer = Filer("name", {"a": 1})

    with caplog.at_level(logging.WARNING):
        filer.set_ftp("ftp-user-1", "ftp-pw-1")

    assert env_entry(filer, "TESK_FTP_USERNAME") == {
        "name": "TESK_FTP_USERNAME",
        "valueFrom": {"secretKeyRef": {"name": "tesk-ftp", "key": "username"}},
    }
    assert env_entry(filer, "TESK_FTP_PASSWORD") == {
        "name": "TESK_FTP_PASSWORD",
        "valueFrom": {"secretKeyRef": {"name": "tesk-ftp", "key": "password"}},
    }
    assert "ftp-user-1" not in str(filer.spec)
    assert "ftp-pw-1" not in str(filer.spec)
    assert not caplog.records


@pytest.mark.parametrize("secret", [None, "", " "])
def test_ftp_credentials_as_values(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    secret: str | None,
) -> None:
    """Test that the credentials are values without a secret, with a warning."""
    if secret is not None:
        monkeypatch.setenv("TESK_FTP_SECRET_NAME", secret)
    filer = Filer("name", {"a": 1})

    with caplog.at_level(logging.WARNING):
        filer.set_ftp("ftp-user-1", "ftp-pw-1")

    assert env_entry(filer, "TESK_FTP_USERNAME") == {
        "name": "TESK_FTP_USERNAME",
        "value": "ftp-user-1",
    }
    assert env_entry(filer, "TESK_FTP_PASSWORD") == {
        "name": "TESK_FTP_PASSWORD",
        "value": "ftp-pw-1",
    }
    assert "TESK_FTP_SECRET_NAME" in caplog.text
    assert "ftp-pw-1" not in caplog.text


@pytest.mark.parametrize(
    "resources",
    [
        {"limits": {"cpu": 1}},
        {"limits": {"cpu": "-1"}},
        {"limits": {"cpu": " 1"}},
        {"limits": {"memory": "1 Gi"}},
        {"limits": {"memory": "NaN"}},
        {"limits": {"memory": "1Qi"}},
        {"requests": ["cpu"]},
        # Not resources of a container
        {"limits": {"cpus": "1"}},
        {"requests": {"mem": "1Gi"}},
        {"requests": []},
        {"limits": ""},
        {"limits": 0},
    ],
)
def test_check_resources_refuses(resources: dict[str, Any]) -> None:
    """Test that what isn't a Kubernetes quantity is refused.

    Also numbers, which the pydantic models of newer clients refuse too,
    but older clients would pass on.
    """
    with pytest.raises(ValueError, match="resources"):
        filer_class._check_resources(resources)


@pytest.mark.parametrize(
    "quantity", ["1", "1.", ".5", "+1", "1k", "1E", "1Ei", "1E3", "1e-3", "1.5Gi"]
)
def test_check_resources_accepts(quantity: str) -> None:
    """Test that quantities in Kubernetes' notations are accepted.

    `1E` is the suffix exa, `1E3` an exponent; a request equal to its limit
    is accepted.
    """
    filer_class._check_resources(
        {"requests": {"memory": quantity}, "limits": {"memory": quantity}}
    )


def test_check_resources_refuses_out_of_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that a quantity that the parser can't compute is refused.

    `parse_quantity` could raise an `ArithmeticError` other than
    `ValueError` (e.g. `decimal.Overflow`), which would otherwise stop the
    taskmaster instead of keeping the default.
    """

    def overflow(quantity: str) -> None:
        raise decimal.Overflow(quantity)

    monkeypatch.setattr(filer_class, "parse_quantity", overflow)

    with pytest.raises(ValueError, match="out of range"):
        filer_class._check_resources({"limits": {"cpu": "1"}})


@pytest.mark.parametrize(
    "resource", ["cpu", "memory", "ephemeral-storage", "hugepages-2Mi", "example.com/x"]
)
def test_check_resources_accepts_resource_names(resource: str) -> None:
    """Test that the resources that a container can have are accepted."""
    filer_class._check_resources({"limits": {resource: "1"}})


def s3_volumes(filer: Filer) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Get the S3 volumes and volume mounts of the filer.

    Args:
        filer: The filer job.

    Returns:
        The volumes and the volume mounts named `s3-conf`.
    """
    volumes = [v for v in filer.getVolumes() if v["name"] == "s3-conf"]
    mounts = [m for m in filer.getVolumeMounts() if m["name"] == "s3-conf"]
    return volumes, mounts


@pytest.mark.parametrize("secret", [None, "", "  "])
def test_s3_secret_not_named(
    monkeypatch: pytest.MonkeyPatch, secret: str | None
) -> None:
    """Test that the filer mounts no S3 secret unless one is named (#185).

    Without `TESK_S3_SECRET_NAME`, a secret `aws-secret` that exists in the
    namespace for another reason must not reach every task's filer.
    """
    if secret is not None:
        monkeypatch.setenv("TESK_S3_SECRET_NAME", secret)
    filer = Filer("name", {"a": 1})

    assert s3_volumes(filer) == ([], [])
    assert "aws-secret" not in str(filer.spec)


@pytest.mark.parametrize(
    ("secret", "name"), [("aws-secret", "aws-secret"), (" tesk-s3 ", "tesk-s3")]
)
def test_s3_secret_named(
    monkeypatch: pytest.MonkeyPatch, secret: str, name: str
) -> None:
    """Test that the filer mounts the S3 secret named in the environment."""
    monkeypatch.setenv("TESK_S3_SECRET_NAME", secret)
    filer = Filer("name", {"a": 1})

    assert s3_volumes(filer) == (
        [
            {
                "name": "s3-conf",
                "secret": {
                    "secretName": name,
                    "items": [
                        {"key": "credentials", "path": "credentials"},
                        {"key": "config", "path": "config"},
                    ],
                    "optional": True,
                },
            }
        ],
        [{"name": "s3-conf", "mountPath": "/aws", "readOnly": True}],
    )


@pytest.mark.parametrize("secret", [None, "tesk-s3"])
def test_s3_environment(monkeypatch: pytest.MonkeyPatch, secret: str | None) -> None:
    """Test that the AWS variables are set with and without an S3 secret.

    Without the secret, they point at files that don't exist, as before
    with an absent `aws-secret`, so that the filer reads no other AWS files.
    """
    if secret is not None:
        monkeypatch.setenv("TESK_S3_SECRET_NAME", secret)
    filer = Filer("name", {"a": 1})

    variables = {e["name"]: e.get("value") for e in filer.getEnv()}
    assert variables["AWS_CONFIG_FILE"] == "/aws/config"
    assert variables["AWS_SHARED_CREDENTIALS_FILE"] == "/aws/credentials"
