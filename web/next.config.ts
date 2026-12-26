import type { NextConfig } from 'next';

const config: NextConfig = {
  output: 'standalone',
  // Compression would buffer the live stream.
  compress: false,
};

export default config;
