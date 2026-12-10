class Rejection(Exception):
    def __init__(self, code, status=409, **detail):
        super().__init__(code)
        self.code = code
        self.status = status
        self.detail = detail

    def payload(self):
        return {'error': self.code, **self.detail}
