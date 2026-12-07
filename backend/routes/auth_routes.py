"""Authentication REST API routes."""
from flask import Blueprint, jsonify, request
from flask_login import current_user, login_user, logout_user
from werkzeug.security import check_password_hash, generate_password_hash
from backend.authentication.auth import (
    authenticate_user,
    create_password_reset_token,
    register_user,
    reset_password_with_token,
)
from backend.database import db
from backend.utilities.helpers import api_login_required, log_user_activity

auth_bp = Blueprint("auth_api", __name__, url_prefix="/api/auth")


@auth_bp.route("/register", methods=["POST"])
def api_register():
    data = request.get_json(silent=True) or request.form.to_dict()
    user, err = register_user(
        username=data.get("username", ""),
        email=data.get("email", ""),
        full_name=data.get("full_name", ""),
        password=data.get("password", ""),
        organization=data.get("organization", ""),
        role="analyst",  # Public self-registration always assigns analyst role
    )
    if err:
        return jsonify({"error": err}), 400
    login_user(user)
    log_user_activity("USER_REGISTERED", "user", user.id, f"Registered analyst user {user.username}")
    return jsonify({"message": "Registration successful", "user": user.to_dict()}), 201


@auth_bp.route("/login", methods=["POST"])
def api_login():
    data = request.get_json(silent=True) or request.form.to_dict()
    user, err = authenticate_user(
        identifier=data.get("username") or data.get("email") or data.get("identifier", ""),
        password=data.get("password", ""),
    )
    if err:
        return jsonify({"error": err}), 401
    remember = bool(data.get("remember", False))
    login_user(user, remember=remember)
    log_user_activity("USER_LOGIN", "user", user.id, f"User {user.username} logged in")
    return jsonify({"message": "Login successful", "user": user.to_dict()})


@auth_bp.route("/logout", methods=["POST"])
@api_login_required
def api_logout():
    uname = current_user.username
    uid = current_user.id
    log_user_activity("USER_LOGOUT", "user", uid, f"User {uname} logged out")
    logout_user()
    return jsonify({"message": "Logged out successfully"})


@auth_bp.route("/profile", methods=["GET", "PUT"])
@api_login_required
def api_profile():
    if request.method == "GET":
        return jsonify({"user": current_user.to_dict()})

    data = request.get_json(silent=True) or {}
    full_name = (data.get("full_name") or "").strip()
    organization = (data.get("organization") or "").strip()
    if full_name:
        current_user.full_name = full_name
    current_user.organization = organization or None

    new_password = data.get("new_password")
    current_password = data.get("current_password")
    if new_password:
        if not current_password or not check_password_hash(current_user.password_hash, current_password):
            return jsonify({"error": "Current password is incorrect."}), 400
        if len(new_password) < 8:
            return jsonify({"error": "New password must be at least 8 characters."}), 400
        current_user.password_hash = generate_password_hash(new_password, method="pbkdf2:sha256")

    db.session.commit()
    log_user_activity("PROFILE_UPDATED", "user", current_user.id, "Updated user profile")
    return jsonify({"message": "Profile updated", "user": current_user.to_dict()})


@auth_bp.route("/forgot-password", methods=["POST"])
def api_forgot_password():
    data = request.get_json(silent=True) or {}
    token, err = create_password_reset_token(data.get("email", ""))
    if err:
        return jsonify({"error": err}), 400
    return jsonify({
        "message": "Password reset token generated. Use this token in the reset step (valid 30 minutes).",
        "reset_token": token,
    })


@auth_bp.route("/reset-password", methods=["POST"])
def api_reset_password():
    data = request.get_json(silent=True) or {}
    ok, err = reset_password_with_token(
        email=data.get("email", ""),
        token=data.get("token", ""),
        new_password=data.get("new_password", ""),
    )
    if not ok:
        return jsonify({"error": err}), 400
    return jsonify({"message": "Password updated successfully. You may now sign in."})
