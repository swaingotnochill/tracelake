import { defineConfig } from '@hey-api/openapi-ts';

export default defineConfig({
  input: '../../openapi/tracelake.openapi.json',
  output: {
    path: 'src/generated',
    clean: true,
  },
});
