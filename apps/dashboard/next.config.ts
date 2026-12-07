import type { NextConfig } from "next"

const nextConfig: NextConfig = {
  async rewrites() {
    const api = process.env.API_BASE_URL ?? "http://127.0.0.1:8000"
    return [
      {
        source: "/api/:path*",
        destination: `${api.replace(/\/$/, "")}/:path*`,
      },
    ]
  },
}
export default nextConfig
