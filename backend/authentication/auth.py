"""Authentication service logic using Werkzeug password hashing and Flask-Login."""
import secrets
from datetime import datetime, timedelta, timezone
from flask_login import LoginManager
from werkzeug.security import check_password_hash, generate_password_hash
from backend.database import db
from backend.models import User
from backend.utilities.helpers import validate_email

login_manager = LoginManager()
login_manager.login_view = "pages.login_page"
login_manager.login_message_category = "warning"


@login_manager.user_loader
def load_user(user_id: str):
    try:
        return db.session.get(User, int(user_id))
    except Exception:
        return None


def register_user(username: str, email: str, full_name: str, password: str, organization: str = "", role: str = "analyst"):
    username = (username or "").strip()
    email = (email or "").strip().lower()
    full_name = (full_name or "").strip()
    organization = (organization or "").strip()

    if len(username) < 3 or len(username) > 64:
        return None, "Username must be between 3 and 64 characters."
    if not validate_email(email):
        return None, "Please enter a valid email address."
    if len(full_name) < 2:
        return None, "Full name is required."
    if not password or len(password) < 8:
        return None, "Password must be at least 8 characters long."
    if role not in ("admin", "analyst"):
        role = "analyst"

    if User.query.filter_by(username=username).first():
        return None, "Username is already registered."
    if User.query.filter_by(email=email).first():
        return None, "Email address is already registered."

    user = User(
        username=username,
        email=email,
        full_name=full_name,
        organization=organization or None,
        password_hash=generate_password_hash(password, method="pbkdf2:sha256"),
        role=role,
        is_active=True,
    )
    db.session.add(user)
    db.session.commit()
    return user, None


def authenticate_user(identifier: str, password: str):
    identifier = (identifier or "").strip()
    if not identifier or not password:
        return None, "Username/email and password are required."

    user = User.query.filter(
        (User.username == identifier) | (User.email == identifier.lower())
    ).first()
    if not user or not check_password_hash(user.password_hash, password):
        return None, "Invalid credentials."
    if not user.is_active:
        return None, "Account is disabled. Contact an administrator."

    user.last_login = datetime.now(timezone.utc).replace(tzinfo=None)
    db.session.commit()
    return user, None


def create_password_reset_token(email: str):
    email = (email or "").strip().lower()
    if not validate_email(email):
        return None, "Enter a valid email address."
    user = User.query.filter_by(email=email).first()
    if not user:
        return None, "No user account matches that email address."
    token = secrets.token_urlsafe(24)
    user.reset_token = token
    user.reset_token_expires = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=30)
    db.session.commit()
    return token, None


def reset_password_with_token(email: str, token: str, new_password: str):
    email = (email or "").strip().lower()
    if not new_password or len(new_password) < 8:
        return False, "New password must be at least 8 characters."
    user = User.query.filter_by(email=email, reset_token=token).first()
    if not user or not user.reset_token_expires:
        return False, "Invalid or expired password reset token."
    if datetime.now(timezone.utc).replace(tzinfo=None) > user.reset_token_expires:
        return False, "Reset token has expired. Request a new one."
    user.password_hash = generate_password_hash(new_password, method="pbkdf2:sha256")
    user.reset_token = None
    user.reset_token_expires = None
    db.session.commit()
    return True, None


def ensure_default_users():
    """Create initial admin and analyst accounts only if no users exist yet."""
    if User.query.count() > 0:
        return
    admin = User(
        username="admin",
        email="admin@portpulse.local",
        full_name="PortPulse Administrator",
        organization="PortPulse Maritime Operations",
        password_hash=generate_password_hash("Admin@PortPulse2026", method="pbkdf2:sha256"),
        role="admin",
        is_active=True,
    )
    analyst = User(
        username="analyst",
        email="analyst@portpulse.local",
        full_name="Maritime Data Analyst",
        organization="PortPulse Analytics Lab",
        password_hash=generate_password_hash("Analyst@PortPulse2026", method="pbkdf2:sha256"),
        role="analyst",
        is_active=True,
    )
    db.session.add_all([admin, analyst])
    db.session.commit()
