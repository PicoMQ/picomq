resource "aws_lb" "http" {
  name               = "${var.project}-http"
  internal           = true
  load_balancer_type = "application"
  security_groups    = [aws_security_group.http.id]
  subnets            = local.private_subnet_ids

  idle_timeout = 120

  tags = {
    Name = "${var.project}-http"
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.http.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "fixed-response"

    fixed_response {
      content_type = "text/plain"
      message_body = "not found"
      status_code  = "404"
    }
  }
}

resource "aws_lb_target_group" "node" {
  for_each = local.nodes

  name        = "${var.project}-${each.key}"
  port        = local.ports.http
  protocol    = "HTTP"
  vpc_id      = local.vpc_id
  target_type = "ip"

  health_check {
    enabled             = true
    path                = "/ready"
    port                = tostring(local.ports.admin)
    protocol            = "HTTP"
    matcher             = "200"
    interval            = 10
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  deregistration_delay = 30

  tags = {
    Name = "${var.project}-${each.key}"
  }
}

resource "aws_lb_listener_rule" "node" {
  for_each = local.nodes

  listener_arn = aws_lb_listener.http.arn
  priority     = each.value.id

  action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.node[each.key].arn
  }

  condition {
    host_header {
      values = [each.value.host]
    }
  }
}
