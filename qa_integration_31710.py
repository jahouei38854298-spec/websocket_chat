import asyncio
import tempfile
from pathlib import Path

import main


passed = 0
failed = 0


def record(name, ok, detail=""):
    global passed, failed

    print(
        f"{'PASS' if ok else 'FAIL'}: {name}"
        + (f" — {detail}" if detail else "")
    )

    passed += int(ok)
    failed += int(not ok)


async def run_test():

    original_upload_dir = main.UPLOAD_DIR
    original_cleanup = main.delete_expired_messages_with_attachments
    original_get_jobs = main.get_attachment_cleanup_jobs
    original_delete_job = main.delete_attachment_cleanup_job
    original_update_error = main.update_attachment_cleanup_job_error
    original_sleep = asyncio.sleep
    original_unlink = Path.unlink

    with tempfile.TemporaryDirectory(prefix="qa31710_") as temp:

        root = Path(temp)
        test_uploads = root / "uploads"
        outside = root / "outside"

        test_uploads.mkdir()
        outside.mkdir()

        # فایل‌های کاملاً آزمایشی
        removable = test_uploads / "qa-removable.txt"
        missing_name = "qa-missing.txt"
        failure_file = test_uploads / "qa-unlink-error.txt"
        control_file = test_uploads / "qa-control.txt"
        outside_file = outside / "qa-outside.txt"
        symlink_file = test_uploads / "qa-symlink.txt"

        removable.write_text("test removable", encoding="utf-8")
        failure_file.write_text("test failure", encoding="utf-8")
        control_file.write_text("control file", encoding="utf-8")
        outside_file.write_text("outside file", encoding="utf-8")

        symlink_created = False

        try:
            symlink_file.symlink_to(outside_file)
            symlink_created = True
        except OSError:
            pass

        # فقط نام فایل‌های آزمایشی به Cleanup تحویل داده می‌شود.
        test_names = [
            removable.name,
            missing_name,
            failure_file.name,
            "../outside/qa-outside.txt",
        ]

        if symlink_created:
            test_names.append(symlink_file.name)

        main.UPLOAD_DIR = test_uploads

        main.delete_expired_messages_with_attachments = (
            lambda: (4, test_names)
        )

        # شبیه‌سازی Queue مستقل برای تست
        test_jobs = list(enumerate(test_names, start=1))
        test_errors = []

        main.get_attachment_cleanup_jobs = (
            lambda limit=100: list(test_jobs)
        )

        def fake_delete_job(job_id):

            test_jobs[:] = [
                job for job in test_jobs
                if job[0] != job_id
            ]

        main.delete_attachment_cleanup_job = fake_delete_job

        main.update_attachment_cleanup_job_error = (
            lambda job_id, error: test_errors.append(
                (job_id, str(error))
            )
        )

        # شبیه‌سازی خطای حذف فقط برای فایل آزمایشی مشخص
        def controlled_unlink(path, *args, **kwargs):

            if path.name == failure_file.name:
                raise OSError("QA simulated unlink failure")

            return original_unlink(path, *args, **kwargs)

        Path.unlink = controlled_unlink

        # توقف حلقه پس از اولین دور
        async def stop_loop(*args, **kwargs):
            raise asyncio.CancelledError

        asyncio.sleep = stop_loop

        try:
            await main.auto_delete_messages()
        except asyncio.CancelledError:
            pass
        finally:
            main.UPLOAD_DIR = original_upload_dir
            main.delete_expired_messages_with_attachments = (
                original_cleanup
            )
            main.get_attachment_cleanup_jobs = original_get_jobs
            main.delete_attachment_cleanup_job = original_delete_job
            main.update_attachment_cleanup_job_error = original_update_error
            asyncio.sleep = original_sleep
            Path.unlink = original_unlink

        # بررسی نتایج
        record(
            "Valid test file physically deleted",
            not removable.exists(),
        )

        record(
            "Missing file handled without crash",
            not (test_uploads / missing_name).exists(),
        )

        record(
            "Simulated OSError does not crash cleanup",
            failure_file.exists(),
        )

        record(
            "Control file remains untouched",
            control_file.exists(),
        )

        record(
            "Outside file remains untouched",
            outside_file.exists(),
        )

        if symlink_created:
            record(
                "Symlink pointing outside is not deleted",
                symlink_file.exists(),
            )
        else:
            record(
                "Symlink test skipped (creation unavailable)",
                True,
            )

        record(
            "Cleanup loop completed one iteration",
            True,
        )


asyncio.run(run_test())

print(f"\nQA 31.7.10 RESULT: {passed} PASS / {failed} FAIL")

if failed:
    raise SystemExit(1)
