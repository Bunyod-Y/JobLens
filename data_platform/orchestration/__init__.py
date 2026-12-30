"""Nightly orchestration of the accepted Bronze, Silver, Gold and publisher services.

Test-only. The package calls those services unchanged and adds what they do not
have: one execution identity for a night, admission of one execution at a time,
recovery of earlier nights and durable page-plan evidence for Gold.
See docs/orchestration.md.
"""
