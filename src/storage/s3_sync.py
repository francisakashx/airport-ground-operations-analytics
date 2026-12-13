"""Amazon S3 synchronization via boto3 with a local directory mirror fallback."""

from pathlib import Path
import shutil


class S3LakeSync:
    """Synchronize raw, curated, and Power BI export artifacts to S3 via boto3."""

    def __init__(
        self,
        bucket: str,
        region: str = "ap-south-1",
        endpoint_url: str | None = None,
        local_mirror_dir: Path | None = None,
    ) -> None:
        self.bucket = bucket
        self.region = region
        self.endpoint_url = endpoint_url
        self.local_mirror_dir = local_mirror_dir
        self._client = None

    @property
    def client(self):
        if self._client is None:
            import boto3

            kwargs = {"region_name": self.region}
            if self.endpoint_url:
                kwargs["endpoint_url"] = self.endpoint_url
            self._client = boto3.client("s3", **kwargs)
        return self._client

    def ensure_bucket(self) -> None:
        """Create the target bucket when running against LocalStack or a fresh account."""
        from botocore.exceptions import ClientError

        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            create_kwargs = {"Bucket": self.bucket}
            if self.region != "us-east-1":
                create_kwargs["CreateBucketConfiguration"] = {
                    "LocationConstraint": self.region
                }
            self.client.create_bucket(**create_kwargs)

    def sync_directory(self, local_dir: Path, s3_prefix: str, use_s3: bool = True) -> list[str]:
        """Upload all files beneath local_dir to s3://<bucket>/<s3_prefix>/..."""
        synced: list[str] = []
        clean_prefix = s3_prefix.strip("/")

        for path in sorted(local_dir.rglob("*")):
            if not path.is_file():
                continue
            rel = path.relative_to(local_dir).as_posix()
            key = f"{clean_prefix}/{rel}" if clean_prefix else rel

            if use_s3:
                self.client.upload_file(str(path), self.bucket, key)
                synced.append(f"s3://{self.bucket}/{key}")
            elif self.local_mirror_dir is not None:
                dest = self.local_mirror_dir / self.bucket / key
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, dest)
                synced.append(str(dest))

        return synced
